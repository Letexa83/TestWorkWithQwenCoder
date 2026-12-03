"""Хранилище SQLite: токены (только hash), заявки, очередь, статистика токенов."""
from __future__ import annotations

import sqlite3
import threading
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
    prompt         TEXT NOT NULL,
    model          TEXT,
    status         TEXT NOT NULL,          -- queued | processing | done | failed
    position       INTEGER,                -- номер в очереди (считает worker)
    attempts       INTEGER NOT NULL DEFAULT 0,
    error          TEXT,
    response       TEXT,
    created_at     TEXT NOT NULL,
    started_at     TEXT,
    finished_at    TEXT,
    tokens_prompt  INTEGER,
    tokens_completion INTEGER,
    tokens_total   INTEGER
);

CREATE INDEX IF NOT EXISTS ix_requests_status ON requests(status);
CREATE INDEX IF NOT EXISTS ix_requests_created ON requests(created_at);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class DB:
    def __init__(self, path: Path | str):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._inited = False
        self.executescript(SCHEMA)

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
        with self._init_lock:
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
                    model: Optional[str]) -> None:
        self.execute(
            "INSERT INTO requests(id, token_id, prompt, model, status, "
            "created_at) VALUES(?,?,?,?,?,?)",
            (rid, token_id, prompt, model, "queued", now_iso()),
        )

    def get_request(self, rid: str) -> Optional[dict[str, Any]]:
        return self.one("SELECT * FROM requests WHERE id=?", (rid,))

    def next_queued(self) -> Optional[dict[str, Any]]:
        return self.one(
            "SELECT * FROM requests WHERE status='queued' ORDER BY created_at ASC "
            "LIMIT 1"
        )

    def queue_snapshot(self) -> list[str]:
        """ID всех заявок в порядке очереди (queued + processing первым)."""
        rows = self.query(
            "SELECT id, status FROM requests WHERE status IN ('queued','processing') "
            "ORDER BY CASE status WHEN 'processing' THEN 0 ELSE 1 END, created_at ASC"
        )
        return [r["id"] for r in rows]

    def set_position(self, rid: str, position: Optional[int]) -> None:
        self.execute("UPDATE requests SET position=? WHERE id=?", (position, rid))

    def mark_processing(self, rid: str) -> None:
        self.execute(
            "UPDATE requests SET status='processing', started_at=?, position=NULL "
            "WHERE id=?", (now_iso(), rid),
        )

    def mark_done(self, rid: str, response: str, tp: int, tc: int) -> None:
        self.execute(
            "UPDATE requests SET status='done', response=?, tokens_prompt=?, "
            "tokens_completion=?, tokens_total=?, error=NULL, finished_at=? "
            "WHERE id=?",
            (response, tp, tc, tp + tc, now_iso(), rid),
        )

    def requeue(self, rid: str, attempts: int, error: str) -> None:
        """Вернуть в конец очереди (created_at обновляется -> будет последним)."""
        self.execute(
            "UPDATE requests SET status='queued', attempts=?, error=?, created_at=? "
            "WHERE id=?",
            (attempts, error, now_iso(), rid),
        )

    def mark_failed(self, rid: str, attempts: int, error: str) -> None:
        self.execute(
            "UPDATE requests SET status='failed', attempts=?, error=?, "
            "finished_at=? WHERE id=?",
            (attempts, error, now_iso(), rid),
        )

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
                     offset: int = 0) -> tuple[int, list[dict[str, Any]]]:
        where, params = [], []
        if status:
            where.append("r.status=?"); params.append(status)
        if token_id:
            where.append("r.token_id=?"); params.append(token_id)
        wsql = ("WHERE " + " AND ".join(where)) if where else ""
        total = self.one(
            f"SELECT COUNT(*) c FROM requests r {wsql}", tuple(params))["c"]
        rows = self.query(
            "SELECT r.id, r.token_id, t.name AS token_name, r.model, r.status, "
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


def new_id() -> str:
    return uuid.uuid4().hex
