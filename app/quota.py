"""Quota manager: charges one unit per SQLite progress-handler callback.

Concurrency model
-----------------
* Several reports can run in parallel inside one round. Each report runs in
  its own thread with its own read connection on access_log.
* All mutations of the quota tables go through ONE writer connection guarded
  by ``self.lock`` (WAL allows the report readers to keep scanning while the
  writer commits small quota updates).
* Every SQLite progress callback calls :meth:`charge`, which checks BOTH the
  per-report limit and the round limit. If the next charge would exceed either
  cap, :class:`QuotaExceeded` is raised and the progress handler returns 1, so
  SQLite aborts the running query with ``OperationalError('interrupted')``.
* Already charged units are never refunded: an interrupted report keeps what
  it consumed, and the other reports continue with whatever remains.
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone

from .database import open_state_connection
from .config import resolve_state_db_path


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class QuotaExceeded(Exception):
    """Raised when the next charge would cross the report or round cap."""

    def __init__(self, reason: str, report_charged: int, report_limit: int,
                 round_charged: int, round_limit: int):
        super().__init__(reason)
        self.reason = reason
        self.report_charged = report_charged
        self.report_limit = report_limit
        self.round_charged = round_charged
        self.round_limit = round_limit


class QuotaManager:
    def __init__(self, app):
        self.app = app
        self._lock = threading.RLock()
        # Dedicated writer connection to the STATE database, created lazily
        # inside the app context. The gateway's own write lock on the access
        # log database can never block this connection (separate file).
        self._writer: sqlite3.Connection | None = None

    @property
    def state_path(self) -> str:
        return resolve_state_db_path(self.app.config)

    # ------------------------------------------------------------------ #
    # low-level helpers
    # ------------------------------------------------------------------ #
    @property
    def writer(self) -> sqlite3.Connection:
        if self._writer is None:
            self._writer = open_state_connection(self.state_path)
        return self._writer

    @staticmethod
    def _row(sql_row: sqlite3.Row | None) -> dict | None:
        return dict(sql_row) if sql_row is not None else None

    # ------------------------------------------------------------------ #
    # round / report lifecycle
    # ------------------------------------------------------------------ #
    def start_round(self, round_limit: int, report_limit: int) -> dict:
        """Open a new round, deactivating any previously active round."""
        if round_limit <= 0 or report_limit <= 0:
            raise ValueError("额度必须为正整数")
        with self._lock:
            db = self.writer
            db.execute("UPDATE round_quota SET active = 0 WHERE active = 1")
            cur = db.execute(
                "INSERT INTO round_quota(started_at, round_limit, report_limit)"
                " VALUES (?,?,?)",
                (_now(), round_limit, report_limit),
            )
            db.commit()
            return self.get_round(cur.lastrowid)

    def get_active_round(self) -> dict | None:
        with self._lock:
            row = self.writer.execute(
                "SELECT * FROM round_quota WHERE active = 1 ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return self._row(row)

    def get_round(self, round_id: int) -> dict:
        with self._lock:
            row = self.writer.execute(
                "SELECT * FROM round_quota WHERE id = ?", (round_id,)
            ).fetchone()
            return self._row(row)

    def list_rounds(self) -> list[dict]:
        with self._lock:
            rows = self.writer.execute(
                "SELECT q.*, "
                "  (SELECT count(*) FROM report_run r WHERE r.round_id = q.id) AS report_count,"
                "  (SELECT count(*) FROM report_run r WHERE r.round_id = q.id"
                "     AND r.status = 'completed') AS completed_count "
                "FROM round_quota q ORDER BY q.id DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def create_report(self, round_id: int) -> dict:
        with self._lock:
            rnd = self.writer.execute(
                "SELECT * FROM round_quota WHERE id = ?", (round_id,)
            ).fetchone()
            if rnd is None:
                raise LookupError("轮次不存在")
            if not rnd["active"]:
                raise RuntimeError("该轮次已结束，不能再新建报表")
            cur = self.writer.execute(
                "INSERT INTO report_run(round_id, started_at, status)"
                " VALUES (?,?, 'running')",
                (round_id, _now()),
            )
            self.writer.commit()
            return self.get_report(cur.lastrowid)

    def get_report(self, report_id: int) -> dict:
        with self._lock:
            row = self.writer.execute(
                "SELECT * FROM report_run WHERE id = ?", (report_id,)
            ).fetchone()
            return self._row(row)

    def list_reports(self, round_id: int) -> list[dict]:
        with self._lock:
            rows = self.writer.execute(
                "SELECT * FROM report_run WHERE round_id = ? ORDER BY id",
                (round_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------ #
    # quota charging — called from the SQLite progress handler
    # ------------------------------------------------------------------ #
    def charge(self, report_id: int) -> None:
        """Charge one unit. Raises QuotaExceeded before crossing either cap."""
        with self._lock:
            rpt = self.writer.execute(
                "SELECT * FROM report_run WHERE id = ?", (report_id,)
            ).fetchone()
            if rpt is None:
                raise QuotaExceeded("报表不存在", 0, 0, 0, 0)
            rnd = self.writer.execute(
                "SELECT * FROM round_quota WHERE id = ?", (rpt["round_id"],)
            ).fetchone()

            next_report = rpt["charged"] + 1
            next_round = rnd["charged"] + 1

            # Per-report cap first, then round cap — either one aborts the run.
            if next_report > rnd["report_limit"]:
                raise QuotaExceeded(
                    f"达到单份报表额度上限（{rnd['report_limit']}），中断该报表",
                    rpt["charged"], rnd["report_limit"],
                    rnd["charged"], rnd["round_limit"],
                )
            if next_round > rnd["round_limit"]:
                raise QuotaExceeded(
                    f"达到整轮额度上限（{rnd['round_limit']}），中断该报表",
                    rpt["charged"], rnd["report_limit"],
                    rnd["charged"], rnd["round_limit"],
                )

            self.writer.execute(
                "UPDATE report_run SET charged = ? WHERE id = ?",
                (next_report, report_id),
            )
            self.writer.execute(
                "UPDATE round_quota SET charged = ? WHERE id = ?",
                (next_round, rnd["id"]),
            )
            self.writer.commit()

    # ------------------------------------------------------------------ #
    # report finalisation
    # ------------------------------------------------------------------ #
    def complete_report(self, report_id: int, elapsed_ms: int,
                        summary_5xx: int, detail_rows: int,
                        snapshot_at: str | None = None) -> None:
        with self._lock:
            self.writer.execute(
                "UPDATE report_run SET status='completed', finished_at=?, "
                "elapsed_ms=?, summary_5xx=?, detail_rows=?, snapshot_at=? "
                "WHERE id=?",
                (_now(), elapsed_ms, summary_5xx, detail_rows, snapshot_at,
                 report_id),
            )
            self.writer.commit()

    def interrupt_report(self, report_id: int, elapsed_ms: int,
                         reason: str, summary_5xx: int | None = None,
                         detail_rows: int | None = None) -> None:
        with self._lock:
            self.writer.execute(
                "UPDATE report_run SET status='interrupted', finished_at=?, "
                "elapsed_ms=?, interrupt_reason=?, summary_5xx=?, detail_rows=? "
                "WHERE id=? AND status='running'",
                (_now(), elapsed_ms, reason, summary_5xx, detail_rows, report_id),
            )
            self.writer.commit()

    def fail_report(self, report_id: int, elapsed_ms: int, reason: str) -> None:
        with self._lock:
            self.writer.execute(
                "UPDATE report_run SET status='failed', finished_at=?, "
                "elapsed_ms=?, interrupt_reason=? WHERE id=? AND status='running'",
                (_now(), elapsed_ms, reason, report_id),
            )
            self.writer.commit()

    # ------------------------------------------------------------------ #
    # payloads / startup reconciliation / upgrade marker
    # ------------------------------------------------------------------ #
    def get_payload_json(self, report_id: int) -> str | None:
        with self._lock:
            row = self.writer.execute(
                "SELECT detail_json FROM report_payload WHERE report_id = ?",
                (report_id,),
            ).fetchone()
            return row["detail_json"] if row is not None else None

    def save_payload(self, report_id: int, detail_json: str) -> None:
        with self._lock:
            self.writer.execute(
                "INSERT OR REPLACE INTO report_payload(report_id, detail_json,"
                " created_at) VALUES (?,?,?)",
                (report_id, detail_json, _now()),
            )
            self.writer.commit()

    def reconcile_stale_running(self) -> int:
        """Mark reports left 'running' by a previous process (crash/restart).

        Called once at application boot before any runner thread exists in
        this process. Their charged units are real and stay recorded; the
        reports are shown as interrupted with the restart reason instead of
        hanging on '运行中' forever.
        """
        reason = "服务重启，运行中的报表随旧进程中止；已扣额度保留"
        with self._lock:
            cur = self.writer.execute(
                "UPDATE report_run SET status='interrupted', finished_at=?, "
                "interrupt_reason=? WHERE status='running'",
                (_now(), reason),
            )
            self.writer.commit()
            return cur.rowcount

    def migration_info(self) -> dict | None:
        from .migrate import get_migration_info
        return get_migration_info(self.state_path)
