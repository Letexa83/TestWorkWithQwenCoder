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
    email       TEXT DEFAULT '',
    note        TEXT DEFAULT '',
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
    started_at     TEXT,                    -- заявка взята из очереди worker'ом
    llm_started_at TEXT,                    -- запрос реально ушёл в LLM
    llm_finished_at TEXT,                   -- ответ LLM получен
    finished_at    TEXT,                    -- обработка завершена (done/failed)
    tokens_prompt  INTEGER,
    tokens_completion INTEGER,
    tokens_total   INTEGER,
    seq            INTEGER,                 -- монотонный порядок (надежнее времени)
    injection_score   INTEGER NOT NULL DEFAULT 0,
    injection_reasons TEXT,                 -- JSON: почему детектор заподозрил инъекцию
    injection_matches TEXT,                -- JSON: какие фрагменты сработали
    suspended_at      TEXT                  -- когда приостановлен на проверку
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
    llm_started_at TEXT,
    llm_finished_at TEXT,
    finished_at    TEXT,
    tokens_prompt  INTEGER,
    tokens_completion INTEGER,
    tokens_total   INTEGER,
    messages       TEXT,
    injection_score   INTEGER,
    injection_reasons TEXT,
    injection_matches TEXT,
    suspended_at      TEXT,
    archived_at    TEXT NOT NULL,
    archive_batch  TEXT                    -- идентификатор партии архивации
);

-- Детальные данные архивированных заявок (отдельная таблица вместо JSON)
CREATE TABLE IF NOT EXISTS archived_request_details (
    id               TEXT PRIMARY KEY,     -- тот же ID заявки
    messages_json    TEXT,                 -- фактические сообщения LLM (JSON)
    injection_reasons TEXT,                -- причины детекции инъекций (JSON)
    injection_matches TEXT,                -- сработавшие правила (JSON)
    error_detail     TEXT,                 -- детальная ошибка
    response_detail  TEXT,                 -- полный ответ LLM
    metadata_json    TEXT                  -- дополнительные метаданные (JSON)
);

-- Партии архивации (вместо JSON-файлов на диске)
CREATE TABLE IF NOT EXISTS archive_batches (
    batch_id     TEXT PRIMARY KEY,
    created_at   TEXT NOT NULL,
    count        INTEGER NOT NULL,
    payload      TEXT                     -- полный снимок заявок в формате JSON
);

-- Индексы для архивных таблиц
CREATE INDEX IF NOT EXISTS ix_arch_batch ON archived_requests(archive_batch);
CREATE INDEX IF NOT EXISTS ix_arch_details_id ON archived_request_details(id);

-- Служебные ключ-значения (состояние шлюза: пауза и т.п.)
CREATE TABLE IF NOT EXISTS gateway_state (
    key   TEXT PRIMARY KEY,
    value TEXT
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
        # Миграция токенов: email и note
        tcols = {r["name"] for r in self.query("PRAGMA table_info(tokens)")}
        if "email" not in tcols:
            self.execute("ALTER TABLE tokens ADD COLUMN email TEXT DEFAULT ''")
        if "note" not in tcols:
            self.execute("ALTER TABLE tokens ADD COLUMN note TEXT DEFAULT ''")
        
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
        
        # миграция «архив в JSON-файлах» -> «архив в БД»:
        # добавляем archive_batch и импортируем старые файлы из <db>/archive/
        if acols and "archive_batch" not in acols:
            self.execute(
                "ALTER TABLE archived_requests ADD COLUMN archive_batch TEXT")
        
        # удаляем legacy-колонку archive_file (NOT NULL constraint causes errors)
        if acols and "archive_file" in acols:
            try:
                # создаём временную таблицу без archive_file
                self.execute("""
                    CREATE TABLE archived_requests_new AS
                    SELECT * FROM archived_requests LIMIT 0
                """)
                cols_new = {r["name"] for r in self.query(
                    "PRAGMA table_info(archived_requests_new)")}
                src_cols = [c for c in acols if c != "archive_file"]
                col_list = ", ".join(src_cols)
                self.execute(f"""
                    INSERT INTO archived_requests_new({col_list})
                    SELECT {col_list} FROM archived_requests
                """)
                self.execute("DROP TABLE archived_requests")
                self.execute(
                    "ALTER TABLE archived_requests_new RENAME TO archived_requests")
            except Exception:
                pass  # если не удалось — игнорируем
        
        self._import_legacy_archive_files()
        # замеры времени (очередь / LLM / всего) для старых БД
        for cn in ("llm_started_at", "llm_finished_at"):
            if cn not in cols:
                self.execute(f"ALTER TABLE requests ADD COLUMN {cn} TEXT")
            if acols and cn not in acols:
                self.execute(
                    f"ALTER TABLE archived_requests ADD COLUMN {cn} TEXT")
        # детекция prompt-инъекций
        inj_cols = {"injection_score": "INTEGER NOT NULL DEFAULT 0",
                    "injection_reasons": "TEXT", "injection_matches": "TEXT",
                    "suspended_at": "TEXT"}
        for cn, decl in inj_cols.items():
            if cn not in cols:
                self.execute(f"ALTER TABLE requests ADD COLUMN {cn} {decl}")
            if acols and cn not in acols:
                self.execute(
                    f"ALTER TABLE archived_requests ADD COLUMN {cn} {decl}")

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
    def add_token(self, tid: str, name: str, token_hash: str,
                  email: str = "", note: str = "") -> None:
        self.execute(
            "INSERT INTO tokens(id, name, token_hash, email, note, created_at) VALUES(?,?,?,?,?,?)",
            (tid, name, token_hash, email or "", note or "", now_iso()),
        )

    def find_token_by_hash(self, token_hash: str) -> Optional[dict[str, Any]]:
        return self.one(
            "SELECT * FROM tokens WHERE token_hash=? AND revoked=0", (token_hash,)
        )

    def list_tokens(self) -> list[dict[str, Any]]:
        return self.query(
            "SELECT id, name, email, note, token_hash, created_at, revoked FROM tokens "
            "ORDER BY created_at DESC"
        )

    def revoke_token(self, tid: str) -> bool:
        cur = self.execute("UPDATE tokens SET revoked=1 WHERE id=?", (tid,))
        return cur.rowcount > 0

    def update_token(self, tid: str, email: Optional[str] = None,
                     note: Optional[str] = None) -> bool:
        """Обновить email и/или заметку токена."""
        updates = []
        params: list = []
        if email is not None:
            updates.append("email=?")
            params.append(email or "")
        if note is not None:
            updates.append("note=?")
            params.append(note or "")
        if not updates:
            return False
        params.append(tid)
        cur = self.execute(
            "UPDATE tokens SET " + ", ".join(updates) + " WHERE id=?",
            tuple(params))
        return cur.rowcount > 0

    def get_token_detail(self, tid: str) -> Optional[dict[str, Any]]:
        """Полная информация о токене (для карточки пользователя)."""
        row = self.one(
            "SELECT id, name, email, note, token_hash, created_at, revoked FROM tokens WHERE id=?",
            (tid,))
        if not row:
            return None
        # добавляем статистику
        row["usage"] = self.usage_by_token(tid)
        row["stats"] = self.user_stats(tid)
        row["by_day"] = self.usage_by_day(tid)
        arch_total, _ = self.list_archived(token_id=tid, limit=1)
        row["archived_total"] = arch_total[0] if arch_total else 0
        return row

    # --------------------------------------------------------------- requests
    def add_request(self, rid: str, token_id: str, prompt: str,
                    model: Optional[str],
                    conversation_id: Optional[str] = None,
                    injection: Optional[dict[str, Any]] = None) -> tuple[str, int]:
        """Добавить заявку. Возвращает (status, queue_position).

        Если передан результат детекции инъекций с suspect=True — заявка
        получает статус 'suspended' (НЕ уходит в LLM до решения админа),
        иначе 'queued' с мгновенным номером в очереди.
        """
        import json as _json
        seq = self.one("SELECT COALESCE(MAX(seq),0)+1 s FROM requests")["s"]
        inj = injection or {}
        suspect = bool(inj.get("suspect"))
        status = "suspended" if suspect else "queued"
        self.execute(
            "INSERT INTO requests(id, token_id, conversation_id, prompt, "
            "prompt_full, model, status, created_at, seq, injection_score, "
            "injection_reasons, injection_matches, suspended_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (rid, token_id, conversation_id, prompt, prompt, model,
             status, now_iso(), seq,
             int(inj.get("score", 0)),
             _json.dumps(inj.get("reasons", []), ensure_ascii=False),
             _json.dumps(inj.get("matches", []), ensure_ascii=False),
             now_iso() if suspect else None),
        )
        self.refresh_positions()
        if suspect:
            return status, None
        row = self.one("SELECT position FROM requests WHERE id=?", (rid,))
        pos = int(row["position"]) if row and row["position"] is not None else 0
        return status, pos

    def refresh_positions(self, paused: bool = False) -> None:
        """Пересчитать номера очереди для всех queued-заявок.

        Вызывается при каждом изменении состава очереди: добавление
        заявки, старт обработки, завершение, ошибка, requeue. Если
        активный (processing) запрос меняется — позиции оставшихся
        пересчитываются заново.
        
        Номера: processing=NULL (вне очереди), queued=1,2,3... (1-based).
        
        При paused=True все queued-заявки получают position=NULL
        (шлюз на паузе — нет активного запроса).
        """
        if paused:
            # шлюз на паузе: все queued получают NULL (нет активного запроса)
            self.execute("UPDATE requests SET position=NULL WHERE status='queued'")
            return
        
        snap = self.queue_snapshot()  # processing первым, затем queued по seq

        # Получаем статусы всех заявок в снимке
        status_map: dict[str, str] = {}
        for rid in snap:
            row = self.one("SELECT status FROM requests WHERE id=?", (rid,))
            if row:
                status_map[rid] = row["status"]

        # Считаем queued-элементы перед каждой позицией
        queued_count_before = 0
        for idx, rid in enumerate(snap):
            status = status_map.get(rid)
            if not status:
                continue
            if status == "processing":
                pass  # будет установлен NULL ниже
            else:
                pos = queued_count_before + 1
                self.execute(
                    "UPDATE requests SET position=? WHERE id=? AND status='queued'",
                    (pos, rid))
                queued_count_before += 1

        # Страховка: у processing позиция всегда NULL
        self.execute("UPDATE requests SET position=NULL WHERE status='processing'")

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
            # attempts инкрементируется только при РЕАЛЬНОЙ отправке в LLM
            # (worker -> begin_llm_attempt); здесь лишь захват заявки.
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

    # ------------------------------------------------------- timing / inject
    def mark_llm_start(self, rid: str) -> None:
        """Запрос реально уходит в LLM — фиксируем момент."""
        self.execute("UPDATE requests SET llm_started_at=? WHERE id=?",
                     (now_iso(), rid))

    def mark_llm_end(self, rid: str) -> None:
        """Ответ LLM получен — фиксируем момент (до сохранения результата)."""
        self.execute("UPDATE requests SET llm_finished_at=? WHERE id=?",
                     (now_iso(), rid))

    @staticmethod
    def _parse_dt(val: Optional[str]):
        if not val:
            return None
        try:
            return datetime.fromisoformat(val)
        except Exception:
            return None

    @classmethod
    def timings(cls, req: dict[str, Any]) -> dict[str, Any]:
        """Замеры по заявке (сек): очередь, обработка LLM, всего.

        queue_seconds   = created_at -> llm_started_at (или -> finished_at,
                        если до LLM не дошло);
        llm_seconds     = llm_started_at -> llm_finished_at (чистое время
                        ответа модели; для старых записей — started->finished);
        total_seconds   = created_at -> finished_at.
        Плюс формат 'Xм Yс' для UI/API.
        """
        created = cls._parse_dt(req.get("created_at"))
        started = cls._parse_dt(req.get("started_at"))
        llm_s = cls._parse_dt(req.get("llm_started_at")) or started
        llm_e = cls._parse_dt(req.get("llm_finished_at"))
        finished = cls._parse_dt(req.get("finished_at"))
        now = datetime.now(timezone.utc)
        if created and created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        def _diff(a, b):
            if a and b:
                return round(max((b - a).total_seconds(), 0.0), 2)
            return None
        q_end = llm_s or finished or now
        llm_end = llm_e or (finished if llm_s else None)
        t_queue = _diff(created, q_end)
        t_llm = _diff(llm_s, llm_end)
        t_total = _diff(created, finished) if finished else _diff(created, now)
        out = {
            "queue_seconds": t_queue,
            "llm_seconds": t_llm,
            "total_seconds": t_total,
            "queue_time_hms": cls._hms(t_queue),
            "llm_time_hms": cls._hms(t_llm),
            "total_time_hms": cls._hms(t_total),
        }
        return out

    @staticmethod
    def _hms(seconds: Optional[float]) -> Optional[str]:
        if seconds is None:
            return None
        s = int(round(seconds))
        m, s = divmod(s, 60)
        h, m = divmod(m, 60)
        if h:
            return f"{h}ч {m}м {s}с"
        if m:
            return f"{m}м {s}с"
        return f"{s}с"

    def set_injection(self, rid: str, score: int, reasons: list[str],
                      matches: list[dict[str, Any]]) -> None:
        import json as _json
        self.execute(
            "UPDATE requests SET injection_score=?, injection_reasons=?, "
            "injection_matches=? WHERE id=?",
            (score, _json.dumps(reasons, ensure_ascii=False),
             _json.dumps(matches, ensure_ascii=False), rid))

    def suspend_request(self, rid: str, error: str,
                        score: int, reasons: list[str],
                        matches: list[dict[str, Any]]) -> None:
        """Приостановить заявку на проверку админом (не уходит в LLM)."""
        import json as _json
        self.execute(
            "UPDATE requests SET status='suspended', error=?, position=NULL, "
            "injection_score=?, injection_reasons=?, injection_matches=?, "
            "suspended_at=? WHERE id=?",
            (error, score, _json.dumps(reasons, ensure_ascii=False),
             _json.dumps(matches, ensure_ascii=False), now_iso(), rid))
        self.refresh_positions()

    def release_suspended(self, rid: str) -> bool:
        """Админ опроверг инъекцию: заявка возвращается в конец очереди."""
        seq = self.one("SELECT COALESCE(MAX(seq),0)+1 s FROM requests")["s"]
        cur = self.execute(
            "UPDATE requests SET status='queued', seq=?, error=NULL, "
            "suspended_at=NULL WHERE id=? AND status='suspended'",
            (seq, rid))
        self.refresh_positions()
        return cur.rowcount > 0

    def confirm_injection(self, rid: str, note: str = "") -> bool:
        """Админ подтвердил инъекцию: заявка отклоняется без отправки в LLM."""
        ts = now_iso()
        req = self.get_request(rid)
        base = (req or {}).get("error") or "Подозрение на prompt-инъекцию"
        err = f"Prompt-инъекция подтверждена администратором. {base}"
        if note:
            err += f" Комментарий: {note}"
        cur = self.execute(
            "UPDATE requests SET status='failed', error=?, finished_at=?, "
            "position=NULL WHERE id=? AND status='suspended'",
            (err, ts, rid))
        self.refresh_positions()
        return cur.rowcount > 0

    def set_messages(self, rid: str, messages_json: str) -> None:
        """Сохранить фактические сообщения, отправленные в LLM (для деталей)."""
        self.execute("UPDATE requests SET messages=? WHERE id=?",
                     (messages_json, rid))

    def mark_done(self, rid: str, response: str, tp: int, tc: int,
                  attempts: int | None = None) -> None:
        """done — только при непустом ответе (защита от «выполнено без ответа»)."""
        if not (response or "").strip():
            raise ValueError("Пустой ответ LLM нельзя сохранять как done")
        att_sql = ", attempts=?" if attempts is not None else ""
        params: list = [response, tp, tc, tp + tc]
        if attempts is not None:
            params.append(attempts)
        params += [now_iso(), rid]
        self.execute(
            f"UPDATE requests SET status='done', response=?, "
            f"prompt_full=COALESCE(prompt_full, prompt), "
            f"tokens_prompt=?, tokens_completion=?, tokens_total=?{att_sql}, "
            f"error=NULL, finished_at=?, position=NULL WHERE id=?",
            tuple(params),
        )
        self.refresh_positions()  # заявка ушла из очереди -> сдвиг номеров

    def requeue(self, rid: str, attempts: int, error: str) -> None:
        """Вернуть в конец очереди (seq обновляется -> будет последней).

        created_at НЕ трогаем: он нужен для честной статистики и сортировки
        истории диалога.
        """
        seq = self.one("SELECT COALESCE(MAX(seq),0)+1 s FROM requests")["s"]
        self.execute(
            "UPDATE requests SET status='queued', attempts=?, error=?, seq=?, "
            "llm_started_at=NULL, llm_finished_at=NULL WHERE id=?",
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

    def cancel_request(self, rid: str) -> bool:
        """Отменить заявку в очереди/паузе: статус 'cancelled', ответ админу."""
        ts = now_iso()
        cur = self.execute(
            "UPDATE requests SET status='cancelled', error='Отменен администратором', "
            "finished_at=?, position=NULL WHERE id=? AND status IN ('queued', 'suspended')",
            (ts, rid),
        )
        if cur.rowcount:
            self.refresh_positions()
        return cur.rowcount > 0

    def delete_from_queue(self, rids: list[str]) -> int:
        """Удалить заявки из очереди (только queued/suspended статусы).
        
        Возвращает количество удалённых заявок.
        """
        cur = self.execute(
            "DELETE FROM requests WHERE id IN (" +
            ",".join(["?"] * len(rids)) + ") AND status IN ('queued', 'suspended')",
            rids,
        )
        if cur.rowcount:
            self.refresh_positions()  # очередь изменилась -> пересчёт номеров
        return cur.rowcount

    def delete_from_queue_batch(self, rids: list[str]) -> tuple[list[dict], int]:
        """Удалить заявки из очереди с возвратом удалённых данных.
        
        Возвращает (список удалённых заявок, количество).
        """
        import json as _json
        deleted: list[dict] = []
        if not rids:
            return deleted, 0
        
        # сначала получаем данные
        for rid in rids:
            row = self.get_request(rid)
            if row and row["status"] in ("queued", "suspended"):
                deleted.append(row)
        
        count = len(deleted)
        if count:
            with self.tx() as c:
                # удаляем из основной таблицы
                for d in deleted:
                    c.execute("DELETE FROM requests WHERE id=?", (d["id"],))
                # чистим диалоги без сообщений
                conv_ids = {d.get("conversation_id") for d in deleted
                           if d.get("conversation_id")}
                for cid in conv_ids:
                    left = c.execute(
                        "SELECT COUNT(*) AS cc FROM requests WHERE conversation_id=?",
                        (cid,)).fetchone()
                    if left and left[0] == 0:
                        c.execute("DELETE FROM conversations WHERE id=?", (cid,))
            self.refresh_positions()
        
        return deleted, count

    # ------------------------------------------------------ пауза шлюза
    def set_paused(self, paused: bool) -> None:
        """Состояние паузы хранится в БД — переживает рестарт сервиса."""
        self.execute(
            "INSERT INTO gateway_state(key, value) VALUES('paused', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("1" if paused else "0",))

    def is_paused(self) -> bool:
        row = self.one(
            "SELECT value FROM gateway_state WHERE key='paused'")
        return bool(row) and row["value"] == "1"

    def return_processing_to_queue(self, reason: str) -> int:
        """Пауза: активные заявки возвращаются в конец очереди.

        Возвращает количество возвращённых заявок.
        """
        rows = self.query(
            "SELECT id FROM requests WHERE status='processing'")
        for r in rows:
            self.requeue(r["id"], 0, reason)  # attempts=0: пауза не «съедает» попытки
        return len(rows)

    def stats(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for st in ("queued", "processing", "done", "failed", "suspended", "cancelled"):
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

    def avg_queue_time_today(self) -> dict[str, Any]:
        """Среднее время ожидания в очереди по запросам за текущий день.

        Время в очереди = created_at -> llm_started_at (для ещё не отданных
        в LLM — до текущего момента). Если за сегодня запросов не было — 0.
        Учитываются и архивные заявки за сегодня.
        """
        day = datetime.now().date().isoformat()
        rows = self.query(
            "SELECT created_at, llm_started_at, started_at, finished_at "
            "FROM requests WHERE date(created_at)=date(?) "
            "UNION ALL "
            "SELECT created_at, llm_started_at, started_at, finished_at "
            "FROM archived_requests WHERE date(created_at)=date(?)",
            (day, day),
        )
        now = datetime.now(timezone.utc)
        vals: list[float] = []
        for r in rows:
            created = self._parse_dt(r["created_at"])
            if created is None:
                continue
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            end = (self._parse_dt(r["llm_started_at"])
                   or self._parse_dt(r["started_at"]))
            if end is not None and end.tzinfo is None:
                end = end.replace(tzinfo=timezone.utc)
            if end is None:
                # заявка ещё в очереди (или отменена до LLM) — считаем до конца
                fin = self._parse_dt(r["finished_at"])
                if fin is not None:
                    if fin.tzinfo is None:
                        fin = fin.replace(tzinfo=timezone.utc)
                    end = fin
                else:
                    end = now
            vals.append(max((end - created).total_seconds(), 0.0))
        avg = round(sum(vals) / len(vals), 2) if vals else 0.0
        return {"avg_queue_seconds": avg,
                "avg_queue_time_hms": self._hms(avg),
                "requests_today": len(vals)}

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
            "r.finished_at, r.llm_started_at, r.llm_finished_at, "
            "r.injection_score, "
            "r.tokens_prompt, r.tokens_completion, r.tokens_total, "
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
    def archive_requests(self, rids: list[str]) -> list[dict[str, Any]]:
        """Перенести заявки из requests в archived_requests (архив в БД).

        Каждая партия архивации дополнительно сохраняется целиком (JSON-снимок)
        в таблицу archive_batches — отдельные файлы на диске не создаются.
        Возвращает перемещённые строки.
        """
        import json as _json
        import uuid as _uuid
        ts = now_iso()
        batch_id = f"batch_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{_uuid.uuid4().hex[:6]}"
        with self.tx() as c:
            moved = self._archive_locked(c, rids, ts, batch_id)
            if not moved:
                return []
            payload = _json.dumps(
                {"archived_at": ts, "count": len(moved), "requests": moved},
                ensure_ascii=False, indent=2, default=str)
            c.execute(
                "INSERT OR REPLACE INTO archive_batches"
                "(batch_id, created_at, count, payload) VALUES(?,?,?,?)",
                (batch_id, ts, len(moved), payload))
        return moved

    def _archive_locked(self, c, rids, ts, batch_id):
        import json as _json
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
            
            # Основные данные — в основную таблицу архива (все колонки nullable)
            cols = ["id", "token_id", "conversation_id", "prompt", "prompt_full", "model",
                    "status", "attempts", "error", "response", "created_at",
                    "started_at", "llm_started_at", "llm_finished_at",
                    "finished_at", "tokens_prompt",
                    "tokens_completion", "tokens_total", "suspended_at"]
            vals = [row.get(cn) for cn in cols]
            c.execute(
                "INSERT OR REPLACE INTO archived_requests(" +
                ",".join(cols) + ", archived_at, archive_batch) "
                "VALUES(" + ",".join(["?"] * len(cols)) + ",?,?)",
                tuple(vals) + (ts, batch_id),
            )
            
            # Детальные данные — в отдельную таблицу (все колонки nullable)
            details_cols = ["id", "messages_json", "injection_reasons",
                           "injection_matches", "error_detail", "response_detail",
                           "metadata_json"]
            details_vals = [
                rid,
                row.get("messages"),           # messages -> messages_json
                row.get("injection_reasons"),  # injection_reasons (JSON-строка)
                row.get("injection_matches"),  # injection_matches (JSON-строка)
                row.get("error"),              # error -> error_detail
                row.get("response"),           # response -> response_detail
                _json.dumps({"prompt_full": row.get("prompt_full")}, ensure_ascii=False),  # metadata
            ]
            c.execute(
                "INSERT OR REPLACE INTO archived_request_details(" +
                ",".join(details_cols) + ") VALUES(" +
                ",".join(["?"] * len(details_cols)) + ")",
                tuple(details_vals),
            )
            
            row["archive_batch"] = batch_id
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

    def _import_legacy_archive_files(self) -> int:
        """Однократная миграция: старые JSON-файлы архива (<db>/archive/*.json)
        импортируются в таблицу archive_batches, сами файлы помечаются
        импортированными (переносятся в <db>/archive/_imported/)."""
        import json as _json
        arch_dir = Path(self.path).parent / "archive"
        if not arch_dir.exists():
            return 0
        imported = 0
        for p in sorted(arch_dir.glob("*.json")):
            try:
                with open(p, encoding="utf-8") as f:
                    payload = _json.load(f)
            except Exception:
                continue
            batch_id = p.stem
            self.execute(
                "INSERT OR IGNORE INTO archive_batches"
                "(batch_id, created_at, count, payload) VALUES(?,?,?,?)",
                (batch_id, str(payload.get("archived_at") or ""),
                 int(payload.get("count") or len(payload.get("requests", []))),
                 _json.dumps(payload, ensure_ascii=False)))
            # проставляем партиям архивированных заявок ссылку на batch_id
            for req in payload.get("requests", []):
                if req.get("id"):
                    self.execute(
                        "UPDATE archived_requests SET archive_batch=? "
                        "WHERE id=? AND archive_batch IS NULL",
                        (batch_id, req["id"]))
            try:  # переносим файл, чтобы не импортировать повторно
                dst_dir = arch_dir / "_imported"
                dst_dir.mkdir(exist_ok=True)
                p.rename(dst_dir / p.name)
            except OSError:
                pass
            imported += 1
        return imported

    def list_archive_batches(self) -> list[dict[str, Any]]:
        rows = self.query(
            "SELECT batch_id, created_at, count FROM archive_batches "
            "ORDER BY created_at DESC")
        return [dict(r) for r in rows]

    def get_archive_batch(self, batch_id: str) -> Optional[dict[str, Any]]:
        r = self.one("SELECT * FROM archive_batches WHERE batch_id=?",
                     (batch_id,))
        if not r:
            return None
        d = dict(r)
        try:
            import json as _json
            d["data"] = _json.loads(d.pop("payload"))
        except Exception:
            d["data"] = None
        return d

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
            "a.archive_batch, SUBSTR(a.prompt,1,200) AS prompt_preview "
            f"FROM archived_requests a LEFT JOIN tokens t ON t.id=a.token_id {wsql} "
            "ORDER BY a.archived_at DESC, a.created_at DESC LIMIT ? OFFSET ?",
            tuple(params) + (limit, offset),
        )
        return total, rows

    def get_archived(self, rid: str) -> Optional[dict[str, Any]]:
        return self.one("SELECT * FROM archived_requests WHERE id=?", (rid,))

    def restore_requests(self, rids: list[str]) -> list[dict[str, Any]]:
        """Вернуть заявки из архива в основную таблицу."""
        import json as _json
        restored: list[dict[str, Any]] = []
        cols = ["id", "token_id", "conversation_id", "prompt", "prompt_full",
                "model", "status", "attempts", "error", "response", "created_at",
                "started_at", "llm_started_at", "llm_finished_at",
                "finished_at", "tokens_prompt",
                "tokens_completion", "tokens_total", "suspended_at"]
        with self.tx() as c:
            for rid in rids:
                r = c.execute("SELECT * FROM archived_requests WHERE id=?",
                              (rid,)).fetchone()
                row = dict(r) if r else None
                if not row:
                    continue
                
                # восстанавливаем детальные данные из отдельной таблицы
                details = c.execute(
                    "SELECT * FROM archived_request_details WHERE id=?",
                    (rid,)).fetchone()
                
                # объединяем основные и детальные данные
                all_cols = list(cols)
                all_vals: list = [row.get(cn) for cn in cols]
                
                if details:
                    # добавляем messages и injection-данные из details
                    extra_cols = ["messages", "injection_score",
                                 "injection_reasons", "injection_matches"]
                    extra_vals = [
                        details.get("messages_json"),  # messages_json -> messages
                        None,                           # injection_score (не хранится)
                        details.get("injection_reasons"),
                        details.get("injection_matches"),
                    ]
                    all_cols.extend(extra_cols)
                    all_vals.extend(extra_vals)
                    
                    c.execute("DELETE FROM archived_request_details WHERE id=?", (rid,))
                
                c.execute(
                    "INSERT OR REPLACE INTO requests(" + ",".join(all_cols) + ") VALUES("
                    + ",".join(["?"] * len(all_cols)) + ")", tuple(all_vals))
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

    def delete_archived(self, rids: list[str]) -> list[dict[str, Any]]:
        """Навсегда удалить заявки из архива (без возврата в requests)."""
        deleted: list[dict[str, Any]] = []
        with self.tx() as c:
            for rid in rids:
                r = c.execute("SELECT * FROM archived_requests WHERE id=?",
                              (rid,)).fetchone()
                if not r:
                    continue
                # удаляем и детальные данные
                c.execute("DELETE FROM archived_request_details WHERE id=?", (rid,))
                c.execute("DELETE FROM archived_requests WHERE id=?", (rid,))
                deleted.append(dict(r))
            # чистим диалоги без сообщений (с учётом удалённых из архива)
            for cid in {d.get("conversation_id") for d in deleted
                        if d.get("conversation_id")}:
                left = c.execute(
                    "SELECT COUNT(*) AS cc FROM requests "
                    "WHERE conversation_id=?", (cid,)).fetchone()
                arch_left = c.execute(
                    "SELECT COUNT(*) AS cc FROM archived_requests "
                    "WHERE conversation_id=?", (cid,)).fetchone()
                if left and arch_left and left[0] == 0 and arch_left[0] == 0:
                    c.execute("DELETE FROM conversations WHERE id=?", (cid,))
        return deleted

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
            "started_at, llm_started_at, llm_finished_at, "
            "finished_at, tokens_prompt, tokens_completion, "
            "tokens_total FROM requests WHERE conversation_id=? "
            "ORDER BY created_at ASC, rowid ASC",
            (cid,),
        )


def new_id() -> str:
    return uuid.uuid4().hex
