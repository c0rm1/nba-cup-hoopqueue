"""Job table (SQLite), shared by the Job Service (writes 'queued') and the Worker
(writes 'running' / 'done' / 'failed'). Pure functions for unit tests."""
import json
import os
import sqlite3
import uuid

FIELDS = ("id", "account_id", "model", "inputs", "result", "status", "error",
          "cost", "idempotency_key", "created_at", "updated_at")


def init_db(path: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with sqlite3.connect(path) as c:
        c.execute("PRAGMA journal_mode=WAL")    # two processes share this file
        c.execute("""CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, account_id INTEGER, model TEXT, inputs TEXT,
            result TEXT, status TEXT, error TEXT, cost INTEGER,
            idempotency_key TEXT UNIQUE,
            created_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
            updated_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))""")


def insert(path: str, account_id: int, model: str, inputs: dict, cost: int,
           idempotency_key: str | None = None) -> str:
    """New job with a UUID4 id and status 'queued'. Result and error start NULL."""
    jid = str(uuid.uuid4())
    with sqlite3.connect(path) as c:
        c.execute("INSERT INTO jobs (id, account_id, model, inputs, status, cost, idempotency_key) "
                  "VALUES (?, ?, ?, ?, 'queued', ?, ?)",
                  (jid, account_id, model, json.dumps(inputs), cost, idempotency_key))
    return jid


def by_idempotency_key(path: str, key: str) -> dict | None:
    with sqlite3.connect(path) as c:
        row = c.execute(f"SELECT {','.join(FIELDS)} FROM jobs WHERE idempotency_key = ?", (key,)).fetchone()
    return _row(row)


def get(path: str, jid: str) -> dict | None:
    with sqlite3.connect(path) as c:
        row = c.execute(f"SELECT {','.join(FIELDS)} FROM jobs WHERE id = ?", (jid,)).fetchone()
    return _row(row)


def set_status(path: str, jid: str, status: str, result: dict | None = None,
               error: str | None = None) -> None:
    """The three cases from the module (Task 4.4): with a result, with an error, or status only."""
    with sqlite3.connect(path) as c:
        if result is not None:
            c.execute("UPDATE jobs SET status=?, result=?, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                      "WHERE id=?", (status, json.dumps(result), jid))
        elif error is not None:
            c.execute("UPDATE jobs SET status=?, error=?, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                      "WHERE id=?", (status, error, jid))
        else:
            c.execute("UPDATE jobs SET status=?, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                      "WHERE id=?", (status, jid))


def _row(row) -> dict | None:
    if not row:
        return None
    d = dict(zip(FIELDS, row))
    d["inputs"] = json.loads(d["inputs"]) if d["inputs"] else None
    d["result"] = json.loads(d["result"]) if d["result"] else None
    return d
