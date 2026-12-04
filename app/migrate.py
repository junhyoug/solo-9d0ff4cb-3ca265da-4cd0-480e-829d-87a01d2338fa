"""Upgrade an old single-file gateway volume to the split layout.

Old release stored everything in ``gateway.db``: ``access_log`` together with
``round_quota`` / ``report_run`` / ``report_payload``. The new release keeps
the gateway log database as-is (the gateway still owns and writes it) and puts
all dashboard bookkeeping into a separate state database (``dashboard.db``).

This module imports the legacy quota tables into the state database while
**preserving the original ids**, so rounds/reports/charged amounts remain
queryable by their old numbers (round #1..#6, report #1..#8, ...).

Restart safety
--------------
* ``migration_state`` holds one row (id=1) with ``status`` running|done.
* Each table is copied inside ONE transaction together with a
  ``migration_checkpoint`` row. A kill at any point either commits the whole
  stage (data + checkpoint) or rolls it back completely.
* On restart, a previous ``running`` attempt is resumed: checkpointed tables
  are skipped, unfinished tables are re-copied idempotently.
* The final ``done`` marker is written in its own transaction after all stages,
  so retrying after a late crash only re-checks checkpoints.
* The legacy source database is only read; it is never modified or dropped.
"""
from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone
from typing import Callable

from .database import (
    LEGACY_QUOTA_TABLES,
    init_state_db,
)

# Column order copied verbatim. Both schemas share these columns; the state
# table additionally has report_run.snapshot_at (nullable, not copied).
_TABLE_COLUMNS: dict[str, list[str]] = {
    "round_quota": [
        "id", "started_at", "round_limit", "report_limit", "charged", "active",
    ],
    "report_run": [
        "id", "round_id", "started_at", "finished_at", "status", "charged",
        "elapsed_ms", "interrupt_reason", "summary_5xx", "detail_rows",
    ],
    "report_payload": ["report_id", "detail_json", "created_at"],
}

StageHook = Callable[[str, dict], None]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _connect_source(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _connect_state(path: str) -> sqlite3.Connection:
    init_state_db(path)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _legacy_table_names(src: sqlite3.Connection) -> set[str]:
    rows = src.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {r[0] for r in rows}


def get_migration_info(state_path: str) -> dict | None:
    """Read the migration marker (used by the web banner / API)."""
    if not os.path.exists(state_path):
        return None
    conn = sqlite3.connect(f"file:{os.path.abspath(state_path)}?mode=ro", uri=True)
    try:
        row = conn.execute(
            "SELECT status, source_path, started_at, finished_at, attempts, "
            "rounds_copied, reports_copied, payloads_copied, detail "
            "FROM migration_state WHERE id = 1"
        ).fetchone()
        if row is None:
            return None
        keys = ["status", "source_path", "started_at", "finished_at", "attempts",
                "rounds_copied", "reports_copied", "payloads_copied", "detail"]
        return dict(zip(keys, row))
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def run_migration(log_path: str, state_path: str,
                  stage_hook: StageHook | None = None,
                  logger=None) -> dict:
    """Run (or resume) the legacy-volume upgrade.

    Returns a summary dict. Safe to call repeatedly; a completed migration is
    a no-op unless ``force`` is not used (there is no force path by design:
    the state DB is the system of record after upgrade).

    ``stage_hook(stage, ctx)`` is called at observable points and may raise to
    simulate an interrupted upgrade (used by the self-test).
    """
    def log(msg: str) -> None:
        if logger is not None:
            logger.info(msg)

    def emit(stage: str, **ctx) -> None:
        if stage_hook is not None:
            stage_hook(stage, ctx)

    summary = {
        "status": "done", "source_path": log_path,
        "rounds_copied": 0, "reports_copied": 0, "payloads_copied": 0,
        "resumed": False, "legacy_tables": [], "detail": "",
    }

    state = _connect_state(state_path)
    src: sqlite3.Connection | None = None
    try:
        # ---- already finished? ------------------------------------------------
        marker = state.execute(
            "SELECT status, attempts FROM migration_state WHERE id = 1"
        ).fetchone()
        if marker is not None and marker["status"] == "done":
            info = get_migration_info(state_path) or {}
            summary.update({
                "status": "done",
                "rounds_copied": info.get("rounds_copied", 0) or 0,
                "reports_copied": info.get("reports_copied", 0) or 0,
                "payloads_copied": info.get("payloads_copied", 0) or 0,
                "resumed": False, "detail": "already migrated",
            })
            log(f"[migrate] state {state_path} already migrated; skip")
            return summary

        # ---- open legacy source (may not exist in a fresh deployment) --------
        legacy_present: list[str] = []
        if os.path.exists(log_path):
            src = _connect_source(log_path)
            names = _legacy_table_names(src)
            legacy_present = [t for t in LEGACY_QUOTA_TABLES if t in names]

        # ---- mark attempt running (atomic upsert of the single marker row) ---
        now = _now()
        if marker is None:
            state.execute(
                "INSERT INTO migration_state(id, status, source_path, started_at,"
                " attempts) VALUES (1,'running',?,?,1)",
                (log_path, now),
            )
        else:
            summary["resumed"] = True
            state.execute(
                "UPDATE migration_state SET status='running', attempts=attempts+1,"
                " source_path=COALESCE(source_path, ?) WHERE id=1",
                (log_path,),
            )
        state.commit()
        log(f"[migrate] upgrade start source={log_path} state={state_path} "
            f"legacy_tables={legacy_present} resumed={summary['resumed']}")
        emit("start", legacy_tables=legacy_present, resumed=summary["resumed"])

        if not legacy_present:
            # Fresh split deployment: the log DB only has access_log (or does
            # not exist yet). Nothing to import; record completion so startup
            # does not re-evaluate on every boot.
            state.execute(
                "UPDATE migration_state SET status='done', finished_at=?, "
                "detail=? WHERE id=1",
                (_now(), "no legacy quota tables in log database"),
            )
            state.commit()
            summary["detail"] = "no-legacy"
            log("[migrate] no legacy quota tables found; marked done")
            emit("done", summary=summary)
            return summary

        # ---- copy each legacy table as one atomic, checkpointed stage ---------
        counts: dict[str, int] = {}
        for table in LEGACY_QUOTA_TABLES:
            if table not in legacy_present:
                counts[table] = 0
                continue
            cp = state.execute(
                "SELECT copied FROM migration_checkpoint WHERE table_name=?",
                (table,),
            ).fetchone()
            if cp is not None:
                counts[table] = cp["copied"]
                log(f"[migrate] {table}: checkpoint found ({cp['copied']} rows), skip")
                emit("table-skip", table=table, copied=cp["copied"])
                continue

            columns = _TABLE_COLUMNS[table]
            col_sql = ",".join(columns)
            rows = src.execute(
                f"SELECT {col_sql} FROM {table} ORDER BY id"
                if table != "report_payload"
                else f"SELECT {col_sql} FROM {table} ORDER BY report_id"
            ).fetchall()
            values = [tuple(r[c] for c in columns) for r in rows]

            # One transaction: data + checkpoint commit together -> a crash
            # never leaves a half-copied table marked as finished.
            with state:
                placeholders = ",".join("?" for _ in columns)
                state.executemany(
                    f"INSERT INTO {table}({col_sql}) VALUES ({placeholders})",
                    values,
                )
                state.execute(
                    "INSERT INTO migration_checkpoint(table_name, copied, finished_at)"
                    " VALUES (?,?,?)",
                    (table, len(values), _now()),
                )
                # Keep AUTOINCREMENT sequences aligned with the preserved ids.
                if table in ("round_quota", "report_run"):
                    state.execute(
                        "INSERT OR REPLACE INTO sqlite_sequence(name, seq)"
                        " SELECT ?, MAX(id) FROM {t}".format(t=table),
                        (table,),
                    )
            counts[table] = len(values)
            log(f"[migrate] {table}: copied {len(values)} rows (ids preserved)")
            emit("table", table=table, copied=len(values))

        rounds_n = counts.get("round_quota", 0)
        reports_n = counts.get("report_run", 0)
        payloads_n = counts.get("report_payload", 0)

        state.execute(
            "UPDATE migration_state SET status='done', finished_at=?, "
            "rounds_copied=?, reports_copied=?, payloads_copied=?, detail=? "
            "WHERE id=1",
            (_now(), rounds_n, reports_n, payloads_n,
             f"imported {rounds_n} rounds / {reports_n} reports / "
             f"{payloads_n} payloads with original ids"),
        )
        state.commit()

        summary.update({
            "rounds_copied": rounds_n,
            "reports_copied": reports_n,
            "payloads_copied": payloads_n,
            "legacy_tables": legacy_present,
            "detail": "imported",
        })
        log(f"[migrate] upgrade complete: {rounds_n} rounds, {reports_n} reports, "
            f"{payloads_n} payloads")
        emit("done", summary=summary)
        return summary
    finally:
        state.close()
        if src is not None:
            src.close()


def migration_banner(state_path: str) -> dict | None:
    """Banner data for the web UI: only show when legacy rows were imported."""
    info = get_migration_info(state_path)
    if not info or info.get("status") != "done":
        return info
    if not (info.get("rounds_copied") or info.get("reports_copied")
            or info.get("payloads_copied")):
        return None
    return info


# Re-exported for convenience in scripts/tests.
__all__ = ["run_migration", "get_migration_info", "migration_banner",
           "init_state_db"]
