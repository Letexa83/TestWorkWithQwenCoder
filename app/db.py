"""Хранилище SQLite: токены (только hash), заявки, очередь, статистика токенов."""
from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS tokens (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    token_hash  TEXT NOT NULL UNIQUE,
    created_at  TEXT NOT NULL,
    revoked     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS requests (
    id             TEXT PRIMARY KEY,
    token_id       TEXT NOT NULL REFERENCES tokens(id),
    conversation_id TEXT,                 -- диалог (контекст для LLM)
    messages       TEXT,                  -- JSON: ПОЛНЫЙ контекст, отправленный в LLM
    prompt         TEXT NOT NULL,         -- промпт пользователя (целиком)
    prompt_full    TEXT,                  -- полная копия промпта (диагностика)
    model          TEXT,
    status         TEXT NOT NULL,          -- queued | processing | done | failed
    position       INTEGER,                -- номер в очереди (считает worker)
    attempts       INTEGER NOT NULL DEFAULT 0,
    error          TEXT,
    response       TEXT,                   -- ответ LLM (целиком, без усечения)
    created_at     TEXT NOT NULL,
    started_at     TEXT,
    finished_at    TEXT,
    tokens_prompt  INTEGER,
    tokens_completion INTEGER,
    tokens_total   INTEGER,
    seq            INTEGER                  -- монотонный порядок (надежнее времени)
);

CREATE TABLE IF NOT EXISTS conversations (
    id         TEXT PRIMARY KEY,
    token_id   TEXT NOT NULL REFERENCES tokens(id),
    title      TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS archived_requests (
    id             TEXT PRIMARY KEY,     -- исходный ID заявки
    token_id       TEXT,
    conversation_id TEXT,
    prompt         TEXT,
    prompt_full    TEXT,                  -- полная копия промпта (диагностика)
    model          TEXT,
    status         TEXT,
    attempts       INTEGER,
    error          TEXT,
    response       TEXT,
    created_at     TEXT,
    started_at     TEXT,
    finished_at    TEXT,
    tokens_prompt  INTEGER,
    tokens_completion INTEGER,
    tokens_total   INTEGER,
    messages       TEXT,
    archived_at    TEXT NOT NULL,
    archive_file   TEXT NOT NULL          -- JSON-файл архива, где лежит запись
);

CREATE INDEX IF NOT EXISTS ix_requests_status ON requests(status);
CREATE INDEX IF NOT EXISTS ix_requests_created ON requests(created_at);
"""
# Индексы, зависящие от колонок, которые могут отсутствовать в старых БД
# (добавляются после _migrate, иначе executescript падает на CREATE INDEX).
POST_MIGRATION_INDEXES = """
CREATE INDEX IF NOT EXISTS ix_requests_conv ON requests(conversation_id);
CREATE INDEX IF NOT EXISTS ix_conversations_token ON conversations(token_id);
CREATE INDEX IF NOT EXISTS ix_arch_token ON archived_requests(token_id);
CREATE INDEX IF NOT EXISTS ix_arch_created ON archived_requests(created_at);
"""


def now_iso() -> str:
    # microseconds важны: при одинаковом времени двух заявок за одну секунду
    # сортировка очереди/истории без них давала неверный порядок (гонка)
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class DB:
    def __init__(self, path: Path | str):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._inited = False
        self.executescript(SCHEMA)
        self._migrate()
        # индексы по «миграционным» колонкам — только после _migrate
        self.conn.executescript(POST_MIGRATION_INDEXES)
        self.conn.commit()

    def _migrate(self) -> None:
        """Мягкая миграция старых БД: добавить новые колонки, если их нет."""
        cols = {r["name"] for r in self.query("PRAGMA table_info(requests)")}
        if "conversation_id" not in cols:
            self.execute("ALTER TABLE requests ADD COLUMN conversation_id TEXT")
        if "messages" not in cols:
            self.execute("ALTER TABLE requests ADD COLUMN messages TEXT")
        # полные тексты для диагностики (могут отсутствовать в старых БД)
        if "prompt_full" not in cols:
            self.execute("ALTER TABLE requests ADD COLUMN prompt_full TEXT")
        if "seq" not in cols:
            # монотонный счётчик порядка заявок; для старых строк — по created_at
            self.execute("ALTER TABLE requests ADD COLUMN seq INTEGER")
            self.execute(
                "UPDATE requests SET seq = rowid WHERE seq IS NULL")
        acols = ({r["name"] for r in self.query("PRAGMA table_info(archived_requests)")}
                 if self.has_table("archived_requests") else set())
        if acols and "prompt_full" not in acols:
            self.execute("ALTER TABLE archived_requests ADD COLUMN prompt_full TEXT")

    def mark_orphan_failed(self) -> int:
        """До старта worker'а: processing-заявки без исполнителя — сироты
        после рестарта сервиса. Помечаем failed, чтобы UI не висел вечно."""
        cur = self.execute(
            "UPDATE requests SET status='failed', error='Прервано остановкой сервиса', "
            "finished_at=? WHERE status='processing'", (now_iso(),))
        self.conn.commit()
        return cur.rowcount

    @property
    def conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(self.path, timeout=30)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA busy_timeout=30000")
            self._local.conn = c
        return c

    def execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        cur = self.conn.execute(sql, params)
        self.conn.commit()
        return cur

    def executescript(self, sql: str) -> None:
        self.conn.executescript(sql)
        self.conn.commit()

    def query(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        rows = self.conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def one(self, sql: str, params: tuple = ()) -> Optional[dict[str, Any]]:
        row = self.conn.execute(sql, params).fetchone()
        return dict(row) if row else None

    @contextmanager
    def tx(self):
        """Транзакция: несколько изменений атомарно (BEGIN IMMEDIATE — блокировка
        записи для других потоков/соединений до commit)."""
        with self._init_lock:
            c = self.conn
            while c.in_transaction:
                c.rollback()  # на случай leftover-транзакции от executescript
            c.execute("BEGIN IMMEDIATE")
            try:
                yield c
                c.commit()
            except Exception:
                c.rollback()
                raise

    # ------------------------------------------------------------------ tokens
    def add_token(self, tid: str, name: str, token_hash: str) -> None:
        self.execute(
            "INSERT INTO tokens(id, name, token_hash, created_at) VALUES(?,?,?,?)",
            (tid, name, token_hash, now_iso()),
        )

    def find_token_by_hash(self, token_hash: str) -> Optional[dict[str, Any]]:
        return self.one(
            "SELECT * FROM tokens WHERE token_hash=? AND revoked=0", (token_hash,)
        )

    def list_tokens(self) -> list[dict[str, Any]]:
        return self.query(
            "SELECT id, name, token_hash, created_at, revoked FROM tokens "
            "ORDER BY created_at DESC"
        )

    def revoke_token(self, tid: str) -> bool:
        cur = self.execute("UPDATE tokens SET revoked=1 WHERE id=?", (tid,))
        return cur.rowcount > 0

    # --------------------------------------------------------------- requests
    def add_request(self, rid: str, token_id: str, prompt: str,
                    model: Optional[str],
                    conversation_id: Optional[str] = None) -> int:
        """Добавить заявку в очередь. Возвращает её номер в очереди.

        Номер проставляется СРАЗУ при добавлении (иначе новый запрос
        показывается с прочерком до первого шага worker'а). Нумерация:
        processing-заявка = 0, queued = 1..N по порядку очереди.
        """
        seq = self.one("SELECT COALESCE(MAX(seq),0)+1 s FROM requests")["s"]
        self.execute(
            "INSERT INTO requests(id, token_id, conversation_id, prompt, "
            "prompt_full, model, status, created_at, seq) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (rid, token_id, conversation_id, prompt, prompt, model,
             "queued", now_iso(), seq),
        )
        self.refresh_positions()
        row = self.one("SELECT position FROM requests WHERE id=?", (rid,))
        return int(row["position"]) if row and row["position"] is not None else 0

    def refresh_positions(self) -> None:
        """Пересчитать номера очереди для всех queued-заявок.

        Вызывается при каждом изменении состава очереди: добавление
        заявки, старт обработки, завершение, ошибка, requeue. Если
        активный (processing) запрос меняется — позиции оставшихся
        пересчитываются заново.
        """
        snap = self.queue_snapshot()  # processing первым, затем queued по seq
        for idx, rid in enumerate(snap):
            pos = idx if idx > 0 else None  # processing — вне очереди
            self.execute(
                "UPDATE requests SET position=? WHERE id=? AND status='queued'",
                (pos, rid))
        # страховка: у processing позиция всегда NULL
        self.execute(
            "UPDATE requests SET position=NULL WHERE status='processing'")

    def get_request(self, rid: str) -> Optional[dict[str, Any]]:
        return self.one("SELECT * FROM requests WHERE id=?", (rid,))

    def next_queued(self) -> Optional[dict[str, Any]]:
        """Взять первую queued-заявку и АТОМАРНО пометить её processing.

        UPDATE ... WHERE id=(...) LIMIT 1 в одной транзакции гарантирует,
        что заявка не будет выдана дважды (несколько worker'ов / повторный
        вход в цикл). Если есть незавершённая ('processing') заявка —
        следующая НЕ отдаётся: новый запрос не уходит в LLM, пока
        предыдущий полностью не обработан.
        """
        with self.tx() as c:
            busy = c.execute(
                "SELECT id FROM requests WHERE status='processing'").fetchone()
            if busy:
                return None
            row = c.execute(
                "SELECT * FROM requests WHERE status='queued' "
                "ORDER BY COALESCE(seq, 9223372036854775807) ASC, "
                "created_at ASC, rowid ASC LIMIT 1").fetchone()
            if not row:
                return None
            req = dict(row)
            c.execute(
                "UPDATE requests SET status='processing', started_at=?, "
                "position=NULL WHERE id=? AND status='queued'",
                (now_iso(), req["id"]))
            check = c.execute("SELECT status FROM requests WHERE id=?",
                              (req["id"],)).fetchone()
            if not check or check[0] != "processing":
                return None
            req["status"] = "processing"
            return req

    def queue_snapshot(self) -> list[str]:
        """ID всех заявок в порядке очереди (queued + processing первым)."""
        rows = self.query(
            "SELECT id, status FROM requests WHERE status IN ('queued','processing') "
            "ORDER BY CASE status WHEN 'processing' THEN 0 ELSE 1 END, "
            "COALESCE(seq, 9223372036854775807) ASC, created_at ASC"
        )
        return [r["id"] for r in rows]

    def set_position(self, rid: str, position: Optional[int]) -> None:
        self.execute("UPDATE requests SET position=? WHERE id=?", (position, rid))

    def mark_processing(self, rid: str) -> None:
        self.execute(
            "UPDATE requests SET status='processing', started_at=?, position=NULL "
            "WHERE id=?", (now_iso(), rid),
        )

    def set_messages(self, rid: str, messages_json: str) -> None:
        """Сохранить фактические сообщения, отправленные в LLM (для деталей)."""
        self.execute("UPDATE requests SET messages=? WHERE id=?",
                     (messages_json, rid))

    def mark_done(self, rid: str, response: str, tp: int, tc: int) -> None:
        """done — только при непустом ответе (защита от «выполнено без ответа»)."""
        if not (response or "").strip():
            raise ValueError("Пустой ответ LLM нельзя сохранять как done")
        self.execute(
            "UPDATE requests SET status='done', response=?, prompt_full=COALESCE(prompt_full, prompt), "
            "tokens_prompt=?, tokens_completion=?, tokens_total=?, error=NULL, finished_at=?, position=NULL "
            "WHERE id=?",
            (response, tp, tc, tp + tc, now_iso(), rid),
        )
        self.refresh_positions()  # заявка ушла из очереди -> сдвиг номеров

    def requeue(self, rid: str, attempts: int, error: str) -> None:
        """Вернуть в конец очереди (seq обновляется -> будет последней).

        created_at НЕ трогаем: он нужен для честной статистики и сортировки
        истории диалога.
        """
        seq = self.one("SELECT COALESCE(MAX(seq),0)+1 s FROM requests")["s"]
        self.execute(
            "UPDATE requests SET status='queued', attempts=?, error=?, seq=? "
            "WHERE id=?",
            (attempts, error, seq, rid),
        )
        self.refresh_positions()  # очередь изменилась -> пересчёт номеров

    def mark_failed(self, rid: str, attempts: int, error: str) -> None:
        self.execute(
            "UPDATE requests SET status='failed', attempts=?, error=?, "
            "finished_at=?, position=NULL WHERE id=?",
            (attempts, error, now_iso(), rid),
        )
        self.refresh_positions()  # заявка ушла из очереди -> сдвиг номеров

    def stats(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for st in ("queued", "processing", "done", "failed"):
            out[st] = self.one(
                "SELECT COUNT(*) c FROM requests WHERE status=?", (st,)
            )["c"]
        tot = self.one(
            "SELECT COALESCE(SUM(tokens_prompt),0) p, "
            "COALESCE(SUM(tokens_completion),0) c, "
            "COALESCE(SUM(tokens_total),0) t FROM requests"
        )
        out.update(tokens_prompt=tot["p"], tokens_completion=tot["c"],
                   tokens_total=tot["t"])
        return out

    def list_requests(self, status: Optional[str] = None,
                     token_id: Optional[str] = None, limit: int = 100,
                     offset: int = 0, date_from: Optional[str] = None,
                     date_to: Optional[str] = None) -> tuple[int, list[dict[str, Any]]]:
        where, params = [], []
        if status:
            where.append("r.status=?"); params.append(status)
        if token_id:
            where.append("r.token_id=?"); params.append(token_id)
        if date_from:
            where.append("date(r.created_at) >= date(?)"); params.append(date_from)
        if date_to:
            where.append("date(r.created_at) <= date(?)"); params.append(date_to)
        wsql = ("WHERE " + " AND ".join(where)) if where else ""
        total = self.one(
            f"SELECT COUNT(*) c FROM requests r {wsql}", tuple(params))["c"]
        rows = self.query(
            "SELECT r.id, r.token_id, r.conversation_id, t.name AS token_name, r.model, r.status, "
            "r.position, r.attempts, r.error, r.created_at, r.started_at, "
            "r.finished_at, r.tokens_prompt, r.tokens_completion, r.tokens_total, "
            "SUBSTR(r.prompt,1,200) AS prompt_preview, "
            "LENGTH(r.response) AS response_len "
            f"FROM requests r LEFT JOIN tokens t ON t.id=r.token_id {wsql} "
            "ORDER BY r.created_at DESC LIMIT ? OFFSET ?",
            tuple(params) + (limit, offset),
        )
        return total, rows

    def usage_by_token(self, tid: str) -> dict[str, Any]:
        row = self.one(
            "SELECT COUNT(*) n, COALESCE(SUM(tokens_prompt),0) p, "
            "COALESCE(SUM(tokens_completion),0) c, COALESCE(SUM(tokens_total),0) t "
            "FROM requests WHERE token_id=?", (tid,),
        )
        return row or {}

    # ------------------------------------------------------- user analytics
    def usage_by_day(self, tid: str) -> list[dict[str, Any]]:
        """Активность пользователя по дням (основная таблица + архив)."""
        rows = self.query(
            "SELECT date(created_at) d, COUNT(*) n, "
            "COALESCE(SUM(tokens_prompt),0) p, "
            "COALESCE(SUM(tokens_completion),0) c, "
            "COALESCE(SUM(tokens_total),0) t, "
            "SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) f "
            "FROM requests WHERE token_id=? GROUP BY d "
            "UNION ALL "
            "SELECT date(created_at) d, COUNT(*) n, "
            "COALESCE(SUM(tokens_prompt),0) p, "
            "COALESCE(SUM(tokens_completion),0) c, "
            "COALESCE(SUM(tokens_total),0) t, "
            "SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) f "
            "FROM archived_requests WHERE token_id=? GROUP BY d",
            (tid, tid),
        )
        agg: dict[str, dict[str, Any]] = {}
        for r in rows:
            a = agg.setdefault(r["d"], {"date": r["d"], "requests": 0,
                                        "tokens_prompt": 0,
                                        "tokens_completion": 0,
                                        "tokens_total": 0, "failed": 0})
            for k_src, k_dst in (("n", "requests"), ("p", "tokens_prompt"),
                                 ("c", "tokens_completion"),
                                 ("t", "tokens_total"), ("f", "failed")):
                a[k_dst] += r[k_src] or 0
        return sorted(agg.values(), key=lambda x: x["date"], reverse=True)

    def user_stats(self, tid: str) -> dict[str, Any]:
        """Сводка по пользователю: статусы/ошибки/модели/диалоги (вкл. архив)."""
        union = ("SELECT id, token_id, conversation_id, prompt, model, status, "
                 "attempts, error, response, created_at, started_at, "
                 "finished_at, tokens_prompt, tokens_completion, tokens_total "
                 "FROM requests WHERE token_id=? UNION ALL "
                 "SELECT id, token_id, conversation_id, prompt, model, status, "
                 "attempts, error, response, created_at, started_at, "
                 "finished_at, tokens_prompt, tokens_completion, tokens_total "
                 "FROM archived_requests WHERE token_id=?")
        params = (tid, tid)
        by_status = self.query(
            f"SELECT status, COUNT(*) n FROM ({union}) GROUP BY status", params)
        by_model = self.query(
            f"SELECT COALESCE(model,'(default)') m, COUNT(*) n, "
            f"COALESCE(SUM(tokens_total),0) t FROM ({union}) GROUP BY m "
            f"ORDER BY n DESC", params)
        errors = self.query(
            f"SELECT id, error, attempts, created_at, finished_at "
            f"FROM ({union}) WHERE status='failed' OR error IS NOT NULL "
            f"ORDER BY created_at DESC LIMIT 50", params)
        tot = self.one(
            f"SELECT COUNT(*) requests, "
            f"COALESCE(SUM(tokens_prompt),0) tokens_prompt, "
            f"COALESCE(SUM(tokens_completion),0) tokens_completion, "
            f"COALESCE(SUM(tokens_total),0) tokens_total, "
            f"MIN(created_at) first_seen, MAX(created_at) last_seen "
            f"FROM ({union})", params) or {}
        convs = self.one(
            "SELECT COUNT(*) c FROM conversations WHERE token_id=?",
            (tid,)) or {}
        tot["by_status"] = {r["status"]: r["n"] for r in by_status}
        tot["by_model"] = by_model
        tot["errors"] = errors
        tot["conversations"] = convs.get("c", 0)
        return tot

    # -------------------------------------------------------------- archive
    def archive_requests(self, rids: list[str],
                         archive_file: str) -> list[dict[str, Any]]:
        """Перенести заявки из requests в archived_requests. Возвращает строки."""
        moved: list[dict[str, Any]] = []
        ts = now_iso()
        with self.tx() as c:
            return self._archive_locked(c, rids, ts, archive_file)

    def _archive_locked(self, c, rids, ts, archive_file):
        moved: list[dict[str, Any]] = []
        for rid in rids:
            cur = c.execute("SELECT * FROM requests WHERE id=?", (rid,))
            r = cur.fetchone()
            row = dict(r) if r else None
            if not row:
                continue
            if row["status"] in ("queued", "processing"):
                raise ValueError(f"Заявка {rid[:8]} ещё в очереди ({row['status']}), "
                                 f"архивировать можно только done/failed")
            row["prompt_full"] = row.get("prompt_full") or row.get("prompt")
            cols = ["id", "token_id", "conversation_id", "prompt", "prompt_full", "model",
                    "status", "attempts", "error", "response", "created_at",
                    "started_at", "finished_at", "tokens_prompt",
                    "tokens_completion", "tokens_total", "messages"]
            vals = [row.get(cn) for cn in cols]
            c.execute(
                "INSERT OR REPLACE INTO archived_requests(" +
                ",".join(cols) + ", archived_at, archive_file) "
                "VALUES(" + ",".join(["?"] * len(cols)) + ",?,?)",
                tuple(vals) + (ts, archive_file),
            )
            c.execute("DELETE FROM requests WHERE id=?", (rid,))
            moved.append(row)
        # чистим диалоги, в которых не осталось сообщений
        for cid in {m.get("conversation_id") for m in moved if m.get("conversation_id")}:
            left = c.execute(
                "SELECT COUNT(*) AS cc FROM requests WHERE conversation_id=?",
                (cid,)).fetchone()
            if left and left[0] == 0:
                c.execute("DELETE FROM conversations WHERE id=?", (cid,))
        return moved

    def list_archived(self, token_id: Optional[str] = None,
                      date_from: Optional[str] = None,
                      date_to: Optional[str] = None,
                      limit: int = 100, offset: int = 0
                      ) -> tuple[int, list[dict[str, Any]]]:
        where, params = [], []
        if token_id:
            where.append("a.token_id=?"); params.append(token_id)
        if date_from:
            where.append("date(a.created_at) >= date(?)"); params.append(date_from)
        if date_to:
            where.append("date(a.created_at) <= date(?)"); params.append(date_to)
        wsql = ("WHERE " + " AND ".join(where)) if where else ""
        total = self.one(
            f"SELECT COUNT(*) c FROM archived_requests a {wsql}",
            tuple(params))["c"]
        rows = self.query(
            "SELECT a.id, a.token_id, t.name AS token_name, a.conversation_id, "
            "a.model, a.status, a.attempts, a.error, a.created_at, a.finished_at, "
            "a.tokens_prompt, a.tokens_completion, a.tokens_total, a.archived_at, "
            "a.archive_file, SUBSTR(a.prompt,1,200) AS prompt_preview "
            f"FROM archived_requests a LEFT JOIN tokens t ON t.id=a.token_id {wsql} "
            "ORDER BY a.archived_at DESC, a.created_at DESC LIMIT ? OFFSET ?",
            tuple(params) + (limit, offset),
        )
        return total, rows

    def get_archived(self, rid: str) -> Optional[dict[str, Any]]:
        return self.one("SELECT * FROM archived_requests WHERE id=?", (rid,))

    def restore_requests(self, rids: list[str]) -> list[dict[str, Any]]:
        """Вернуть заявки из архива в основную таблицу."""
        restored: list[dict[str, Any]] = []
        cols = ["id", "token_id", "conversation_id", "prompt", "prompt_full",
                "model", "status", "attempts", "error", "response", "created_at",
                "started_at", "finished_at", "tokens_prompt",
                "tokens_completion", "tokens_total", "messages"]
        with self.tx() as c:
            for rid in rids:
                r = c.execute("SELECT * FROM archived_requests WHERE id=?",
                              (rid,)).fetchone()
                row = dict(r) if r else None
                if not row:
                    continue
                vals = [row.get(cn) for cn in cols]
                c.execute(
                    "INSERT OR REPLACE INTO requests(" + ",".join(cols) + ") VALUES("
                    + ",".join(["?"] * len(cols)) + ")", tuple(vals))
                c.execute("DELETE FROM archived_requests WHERE id=?", (rid,))
                if row.get("conversation_id"):
                    conv = c.execute("SELECT id FROM conversations WHERE id=?",
                                     (row["conversation_id"],)).fetchone()
                    if not conv:  # диалог удалён вместе с историей — воссоздаём
                        c.execute(
                            "INSERT INTO conversations(id, token_id, title, "
                            "created_at, updated_at) VALUES(?,?,?,?,?)",
                            (row["conversation_id"], row["token_id"] or "", None,
                             now_iso(), now_iso()))
                restored.append(row)
        return restored

    # ---------------------------------------------------------- conversations
    def create_conversation(self, cid: str, token_id: str,
                            title: Optional[str] = None) -> None:
        t = now_iso()
        self.execute(
            "INSERT INTO conversations(id, token_id, title, created_at, updated_at)"
            " VALUES(?,?,?,?,?)", (cid, token_id, title, t, t),
        )

    def get_conversation(self, cid: str) -> Optional[dict[str, Any]]:
        return self.one("SELECT * FROM conversations WHERE id=?", (cid,))

    def touch_conversation(self, cid: str) -> None:
        self.execute("UPDATE conversations SET updated_at=? WHERE id=?",
                     (now_iso(), cid))

    def rename_conversation(self, cid: str, title: str) -> bool:
        cur = self.execute("UPDATE conversations SET title=? WHERE id=?",
                           (title, cid))
        return cur.rowcount > 0

    def delete_conversation(self, cid: str) -> bool:
        """Удалить диалог и его заявки."""
        self.execute("DELETE FROM requests WHERE conversation_id=?", (cid,))
        cur = self.execute("DELETE FROM conversations WHERE id=?", (cid,))
        return cur.rowcount > 0

    def list_conversations(self, token_id: str) -> list[dict[str, Any]]:
        rows = self.query(
            "SELECT c.id, c.title, c.created_at, c.updated_at, "
            "(SELECT COUNT(*) FROM requests r WHERE r.conversation_id=c.id) "
            "  AS request_count "
            "FROM conversations c WHERE c.token_id=? "
            "ORDER BY c.updated_at DESC", (token_id,),
        )
        return rows

    def history_messages(self, cid: str, limit: int = 20) -> list[dict[str, str]]:
        """Последние completed сообщения диалога в хронологическом порядке.

        Порядок: created_at + rowid (created_at с точностью до секунды может
        совпадать у соседних сообщений — сортировка только по нему иногда
        переставляла реплики местами и портила контекст LLM).
        Включает и архивные сообщения диалога.
        """
        rows = self.query(
            "SELECT prompt, response, created_at FROM requests "
            "WHERE conversation_id=? AND status='done' AND response IS NOT NULL "
            "ORDER BY created_at DESC, rowid DESC LIMIT ?", (cid, limit),
        )
        arch_limit = max(limit - len(rows), 0)
        if arch_limit and self.has_table("archived_requests"):
            arch = self.query(
                "SELECT prompt, response, created_at FROM archived_requests "
                "WHERE conversation_id=? AND status='done' "
                "AND response IS NOT NULL "
                "ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (cid, arch_limit))
            rows = arch + rows  # архив — более старые
        msgs: list[dict[str, str]] = []
        for r in reversed(rows):
            msgs.append({"role": "user", "content": r["prompt"]})
            if r["response"]:
                msgs.append({"role": "assistant", "content": r["response"]})
        return msgs

    def has_table(self, name: str) -> bool:
        return bool(self.one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            (name,)))

    def conversation_requests(self, cid: str) -> list[dict[str, Any]]:
        return self.query(
            "SELECT id, prompt, response, status, error, attempts, created_at, "
            "started_at, finished_at, tokens_prompt, tokens_completion, "
            "tokens_total FROM requests WHERE conversation_id=? "
            "ORDER BY created_at ASC, rowid ASC",
            (cid,),
        )


def new_id() -> str:
    return uuid.uuid4().hex
