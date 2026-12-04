"""SQLite setup: gateway access log (original volume) and dashboard state.

Two databases, one volume
-------------------------
* ``DB_PATH`` (default ``/data/gateway.db``) is the gateway's original access-log
  library. The gateway keeps appending/backfilling ``access_log`` there, possibly
  inside a write transaction that stays uncommitted for a long time. The
  dashboard opens this file only for snapshot reads of ``access_log``; it never
  writes quota bookkeeping here, so the gateway's writer lock cannot block
  charging or report persistence.
* ``STATE_DB_PATH`` (default ``/data/dashboard.db``) holds the dashboard's
  round / report / quota / payload tables. All quota writes go through the
  single guarded writer connection to this file.

An old single-file volume (quota tables living next to ``access_log`` in
``gateway.db``) is imported into the state database by :mod:`app.migrate`,
preserving the original ids.
"""
from __future__ import annotations

import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

from flask import current_app, g

# --------------------------------------------------------------------------- #
# Schemas
# --------------------------------------------------------------------------- #
ACCESS_LOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS access_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         TEXT    NOT NULL,          -- ISO-8601 request time
    method     TEXT    NOT NULL,
    path       TEXT    NOT NULL,
    status     INTEGER NOT NULL,          -- HTTP status code
    latency_ms INTEGER NOT NULL,
    upstream   TEXT    NOT NULL
);
"""

# Dashboard bookkeeping. One row = one round; one report_run row = one report.
STATE_SCHEMA = """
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
    detail_rows   INTEGER,
    snapshot_at   TEXT                     -- 开查快照时间（ISO，观测用）
);

CREATE INDEX IF NOT EXISTS idx_report_round ON report_run(round_id);

-- Delivered detail payload (only completed reports get a row here).
CREATE TABLE IF NOT EXISTS report_payload (
    report_id  INTEGER PRIMARY KEY REFERENCES report_run(id),
    detail_json TEXT   NOT NULL,
    created_at  TEXT   NOT NULL
);

-- Crash-safe legacy-volume upgrade bookkeeping (see app/migrate.py).
CREATE TABLE IF NOT EXISTS migration_state (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    status          TEXT    NOT NULL,      -- running | done | skipped
    source_path     TEXT,
    started_at      TEXT,
    finished_at     TEXT,
    attempts        INTEGER NOT NULL DEFAULT 0,
    rounds_copied   INTEGER NOT NULL DEFAULT 0,
    reports_copied  INTEGER NOT NULL DEFAULT 0,
    payloads_copied INTEGER NOT NULL DEFAULT 0,
    detail          TEXT
);

-- Per-table checkpoints so an interrupted upgrade resumes instead of restarting.
CREATE TABLE IF NOT EXISTS migration_checkpoint (
    table_name  TEXT PRIMARY KEY,
    copied      INTEGER NOT NULL,
    finished_at TEXT NOT NULL
);
"""

# Tables that the pre-split (baseline) release kept inside gateway.db.
LEGACY_QUOTA_TABLES = ("round_quota", "report_run", "report_payload")

# NOTE: deliberately NO index on access_log(status). A full table scan keeps
# firing the SQLite progress handler at the configured fixed step, which is the
# mechanism used to charge quota while a report query is running.


# --------------------------------------------------------------------------- #
# Connection factories
# --------------------------------------------------------------------------- #
def _connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # WAL lets report reader threads read while the state writer commits small
    # quota updates. busy_timeout rides out brief writer contention.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def get_log_db_path() -> str:
    return current_app.config["DB_PATH"]


def get_state_db_path() -> str:
    from .config import resolve_state_db_path
    return resolve_state_db_path(current_app.config)


def open_log_connection(path: str | None = None) -> sqlite3.Connection:
    """Connection for report scans / access-log reads.

    Opened in autocommit (``isolation_level=None``) so callers can pin one
    explicit read transaction (``BEGIN`` ... ``COMMIT``) spanning BOTH query
    phases; every SELECT inside then shares the snapshot taken at report start.
    ``query_only`` guarantees the dashboard can never mutate the gateway log.
    """
    path = path or get_log_db_path()
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False,
                           isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA query_only=ON")
    return conn


def open_state_connection(path: str | None = None) -> sqlite3.Connection:
    """Connection to the dashboard state database (quota + results)."""
    path = path or get_state_db_path()
    return _connect(path)


# Backwards-compatible name for code/tests that imported the old worker helper.
def open_worker_db() -> sqlite3.Connection:
    return open_state_connection()


def log_schema_exists(path: str) -> bool:
    """Whether the gateway access_log table already exists in ``path``.

    Checked read-only so application boot never needs a write lock on the
    gateway's log database (the gateway may hold a long write transaction).
    """
    if not path or not os.path.exists(path):
        return False
    uri = "file:" + os.path.abspath(path).replace("?", "%3F").replace("#", "%23") + "?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=10)
    except sqlite3.Error:
        return False
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='access_log'"
        ).fetchone()
        return row is not None
    except sqlite3.Error:
        return False
    finally:
        conn.close()


def init_log_db(path: str) -> None:
    """Create the access_log table if missing. Safe to call repeatedly.

    When the table already exists (the normal case for a gateway-owned volume,
    including an old upgraded volume), this performs NO write on the log
    database, so a held gateway write transaction cannot block startup.
    """
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if log_schema_exists(path):
        return
    conn = _connect(path)
    try:
        conn.executescript(ACCESS_LOG_SCHEMA)
        conn.commit()
    finally:
        conn.close()


def init_state_db(path: str) -> None:
    """Create the dashboard state schema if missing. Safe to call repeatedly."""
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    conn = _connect(path)
    try:
        conn.executescript(STATE_SCHEMA)
        conn.commit()
    finally:
        conn.close()


def init_db(path: str) -> None:
    """Legacy-friendly alias: initialise the gateway access-log database."""
    init_log_db(path)


def legacy_tables_present(path: str) -> list[str]:
    """Return the legacy quota tables found in a (possibly old-volume) DB."""
    if not os.path.exists(path):
        return []
    conn = sqlite3.connect(f"file:{os.path.abspath(path)}?mode=ro", uri=True,
                          timeout=10)
    try:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
        found = {r[0] for r in rows}
        return [t for t in LEGACY_QUOTA_TABLES if t in found]
    finally:
        conn.close()


def seed_access_log(path: str, rows: int) -> int:
    """Populate access_log with demo gateway traffic if it is empty.

    Returns the number of rows inserted (0 when data already existed).
    """
    conn = _connect(path)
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
# Flask-scoped connections (request handlers / page queries).
# --------------------------------------------------------------------------- #
def get_db() -> sqlite3.Connection:
    """Flask-scoped connection to the gateway access-log database."""
    if "db" not in g:
        g.db = open_log_connection()
    return g.db


def get_state_db() -> sqlite3.Connection:
    """Flask-scoped connection to the dashboard state database."""
    if "state_db" not in g:
        g.state_db = open_state_connection()
    return g.state_db


def close_db(_exc=None) -> None:
    db = g.pop("db", None)
    if db is not None:
        db.close()
    state_db = g.pop("state_db", None)
    if state_db is not None:
        state_db.close()
