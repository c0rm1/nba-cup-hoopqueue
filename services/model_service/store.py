"""Model catalogue storage (SQLite). Kept free of FastAPI so it can be unit-tested."""
import os
import sqlite3

SEED = [
    # fullname, shortname, endpoint, cost (credits), description
    ("hoops/wp:1.0", "wp", "/predict", 1, "Live win probability from score, clock and possession"),
    ("hoops/elo:1.0", "elo", "/predict", 2, "Pre-game win probability and spread from Elo ratings"),
    ("hoops/sim:1.0", "sim", "/predict", 3, "Monte Carlo of remaining possessions: win, OT and margin range"),
]
FIELDS = ("fullname", "shortname", "endpoint", "cost", "description")


def init_db(path: str, runner_url: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with sqlite3.connect(path) as c:
        c.execute("""CREATE TABLE IF NOT EXISTS models (
            fullname TEXT, shortname TEXT PRIMARY KEY, endpoint TEXT,
            cost INTEGER NOT NULL, description TEXT)""")
        for full, short, ep, cost, desc in SEED:
            c.execute("INSERT OR IGNORE INTO models VALUES (?,?,?,?,?)",
                      (full, short, runner_url.rstrip("/") + ep, cost, desc))


def all_models(path: str) -> list[dict]:
    with sqlite3.connect(path) as c:
        rows = c.execute(f"SELECT {','.join(FIELDS)} FROM models ORDER BY cost").fetchall()
    return [dict(zip(FIELDS, r)) for r in rows]


def get_model(path: str, shortname: str) -> dict | None:
    """One model by short name, or None. (Module Task 1 is this pattern.)"""
    with sqlite3.connect(path) as c:
        row = c.execute(f"SELECT {','.join(FIELDS)} FROM models WHERE shortname = ?",
                        (shortname,)).fetchone()        # parameterised: no SQL injection
    return dict(zip(FIELDS, row)) if row else None
