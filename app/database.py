"""SQLite setup for the gateway access log and the quota bookkeeping tables."""
from __future__ import annotations

import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

from flask import current_app, g

SCHEMA = """
CREATE TABLE IF NOT EXISTS access_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         TEXT    NOT NULL,          -- ISO-8601 request time
    method     TEXT    NOT NULL,
    path       TEXT    NOT NULL,
    status     INTEGER NOT NULL,          -- HTTP status code
    latency_ms INTEGER NOT NULL,
    upstream   TEXT    NOT NULL
);

-- One row = one "round" (一轮). A fresh round is started from the page.
CREATE TABLE IF NOT EXISTS round_quota (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at  TEXT    NOT NULL,
    round_limit INTEGER NOT NULL,         -- 整轮额度上限
    report_limit INTEGER NOT NULL,        -- 单份报表额度上限
    charged     INTEGER NOT NULL DEFAULT 0,  -- 本轮已扣额度（汇总+明细累计）
    active      INTEGER NOT NULL DEFAULT 1
);

-- One row = one report (一份报表) inside a round.
CREATE TABLE IF NOT EXISTS report_run (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id      INTEGER NOT NULL REFERENCES round_quota(id),
    started_at    TEXT    NOT NULL,
    finished_at   TEXT,
    status        TEXT    NOT NULL,        -- running|completed|interrupted|failed
    charged       INTEGER NOT NULL DEFAULT 0,  -- 该报表实扣额度
    elapsed_ms    INTEGER,
    interrupt_reason TEXT,                 -- 中断原因
    summary_5xx   INTEGER,
    detail_rows   INTEGER
);

CREATE INDEX IF NOT EXISTS idx_report_round ON report_run(round_id);

-- Delivered detail payload (only completed reports get a row here).
CREATE TABLE IF NOT EXISTS report_payload (
    report_id  INTEGER PRIMARY KEY REFERENCES report_run(id),
    detail_json TEXT   NOT NULL,
    created_at  TEXT   NOT NULL
);
"""

# NOTE: deliberately NO index on access_log(status). A full table scan keeps
# firing the SQLite progress handler at the configured fixed step, which is the
# mechanism used to charge quota while a report query is running.


def get_db_path() -> str:
    return current_app.config["DB_PATH"]


def _open(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # WAL lets several report threads read while the writer connection updates
    # the quota tables concurrently.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db(path: str) -> None:
    """Create schema if missing. Safe to call repeatedly."""
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    conn = _open(path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()


def seed_access_log(path: str, rows: int) -> int:
    """Populate access_log with demo gateway traffic if it is empty.

    Returns the number of rows inserted (0 when data already existed).
    """
    conn = _open(path)
    try:
        existing = conn.execute("SELECT count(*) FROM access_log").fetchone()[0]
        if existing:
            return 0
        random.seed(20261204)
        methods = ["GET", "GET", "GET", "POST", "PUT", "DELETE"]
        paths = [
            "/api/gateway/routes",
            "/api/gateway/upstreams",
            "/api/gateway/health",
            "/api/orders",
            "/api/payments",
            "/api/users/profile",
            "/api/search",
            "/api/cart/items",
            "/api/inventory/check",
            "/api/notifications",
            "/auth/token",
            "/metrics",
        ]
        upstreams = ["up-eu-1", "up-eu-2", "up-us-1", "up-ap-1", "up-canary"]
        base = datetime.now(timezone.utc) - timedelta(hours=24)
        batch = []
        for i in range(rows):
            r = i % 100
            if r < 5:                       # 5% 5xx
                status = random.choice([500, 502, 503, 504])
            elif r < 9:                     # 4% 4xx
                status = random.choice([400, 401, 403, 404, 429])
            else:                           # 91% 2xx
                status = random.choice([200, 200, 200, 201, 204])
            ts = (base + timedelta(milliseconds=i * 287)).isoformat(timespec="seconds")
            batch.append((
                ts,
                random.choice(methods),
                random.choice(paths),
                status,
                random.randint(2, 480),
                random.choice(upstreams),
            ))
        conn.executemany(
            "INSERT INTO access_log(ts, method, path, status, latency_ms, upstream)"
            " VALUES (?,?,?,?,?,?)",
            batch,
        )
        conn.commit()
        return rows
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# Flask-scoped connection (used by request handlers for quota/page queries).
# Report worker threads open their own dedicated connections via open_worker_db.
# --------------------------------------------------------------------------- #
def get_db() -> sqlite3.Connection:
    if "db" not in g:
        g.db = _open(get_db_path())
    return g.db


def close_db(_exc=None) -> None:
    db = g.pop("db", None)
    if db is not None:
        db.close()


def open_worker_db() -> sqlite3.Connection:
    """A standalone connection for a background report worker thread."""
    return _open(get_db_path())
