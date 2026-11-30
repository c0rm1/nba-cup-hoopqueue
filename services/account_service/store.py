"""Accounts and credits (SQLite). Pure functions, raise ValueError/LookupError;
main.py turns those into HTTP status codes."""
import os
import sqlite3

INITIAL_CREDITS = 5


class InsufficientCredits(Exception):
    pass


def init_db(path: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with sqlite3.connect(path) as c:
        c.execute(f"""CREATE TABLE IF NOT EXISTS accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE NOT NULL,
            credits INTEGER NOT NULL DEFAULT {INITIAL_CREDITS} CHECK (credits >= 0))""")


def create(path: str, name: str) -> dict:
    with sqlite3.connect(path) as c:
        try:
            cur = c.execute("INSERT INTO accounts (name) VALUES (?)", (name,))
        except sqlite3.IntegrityError:
            raise ValueError("Account exists")
        return {"id": cur.lastrowid, "name": name, "credits": INITIAL_CREDITS}


def get(path: str, account_id: int) -> dict:
    with sqlite3.connect(path) as c:
        row = c.execute("SELECT id, name, credits FROM accounts WHERE id = ?", (account_id,)).fetchone()
    if not row:
        raise LookupError("Account not found")
    return {"id": row[0], "name": row[1], "credits": row[2]}


def add(path: str, account_id: int, amount: int) -> int:
    if amount <= 0:
        raise ValueError("Amount must be positive")
    with sqlite3.connect(path) as c:
        cur = c.execute("UPDATE accounts SET credits = credits + ? WHERE id = ?", (amount, account_id))
        if cur.rowcount == 0:
            raise LookupError("Account not found")
        return c.execute("SELECT credits FROM accounts WHERE id = ?", (account_id,)).fetchone()[0]


def deduct(path: str, account_id: int, amount: int) -> int:
    """Validation order matches the module brief: amount, existence, balance.

    The UPDATE carries its own guard (credits >= amount), so two simultaneous
    requests can't both spend the last credit. Read-then-write would let them,
    because both reads see the old balance (a lost update)."""
    if amount <= 0:
        raise ValueError("Amount must be positive")
    with sqlite3.connect(path) as c:
        if c.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone() is None:
            raise LookupError("Account not found")
        cur = c.execute("UPDATE accounts SET credits = credits - ? WHERE id = ? AND credits >= ?",
                        (amount, account_id, amount))
        if cur.rowcount == 0:
            raise InsufficientCredits("Insufficient credits")
        return c.execute("SELECT credits FROM accounts WHERE id = ?", (account_id,)).fetchone()[0]
