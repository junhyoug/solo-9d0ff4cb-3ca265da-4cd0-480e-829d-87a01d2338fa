"""Report execution: summary (5xx total) + detail (recent 5xx requests).

A report only counts as delivered when BOTH phases finish. If the SQLite
progress handler aborts either phase because the next charge would exceed the
per-report or round cap, the report is marked interrupted, the units already
charged stay consumed, and the remaining reports keep using the leftover quota.

Snapshot semantics
------------------
The scan connection is opened in autocommit mode and one explicit read
transaction (``BEGIN``) is held across BOTH phases. In WAL mode that pins the
committed snapshot as of report start: a log backfill committed while the
report is running (even between the summary and detail queries) is invisible
to this report and is picked up only by later reports. The gateway's own write
transaction on the log file does not block these reads, and quota writes go to
the separate state database, so a long-held backfill lock never stalls charging.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Callable

from .database import open_log_connection
from .quota import QuotaExceeded

SUMMARY_SQL = "SELECT count(*) FROM access_log WHERE status >= 500 AND status < 600"
DETAIL_SQL = (
    "SELECT id, ts, method, path, status, latency_ms, upstream"
    " FROM access_log WHERE status >= 500 AND status < 600"
    " ORDER BY id DESC LIMIT ?"
)


class ReportRunner:
    def __init__(self, app, quota_manager):
        self.app = app
        self.quota = quota_manager
        self.threads: dict[int, threading.Thread] = {}
        self._threads_lock = threading.Lock()
        # Observability/test seam: invoked as
        #   phase_hook(report_id, "summary"|"detail", {"summary_5xx":..}|{"detail_rows":..})
        # from the worker thread. Exceptions from the hook are logged only and
        # never fail the report.
        self.phase_hook: Callable[..., None] | None = None

    def start(self, report_id: int) -> None:
        """Launch a report in a background thread (multiple may run in parallel)."""
        thread = threading.Thread(
            target=self._run_safely, args=(report_id,), daemon=True,
            name=f"report-{report_id}",
        )
        with self._threads_lock:
            self.threads[report_id] = thread
        thread.start()

    def _run_safely(self, report_id: int) -> None:
        try:
            with self.app.app_context():
                self._run(report_id)
        except Exception as exc:  # pragma: no cover - last-resort guard
            with self.app.app_context():
                self.quota.fail_report(report_id, 0, f"工作线程异常: {exc!r}")

    def _emit_phase(self, report_id: int, phase: str, info: dict) -> None:
        hook = self.phase_hook
        if hook is None:
            return
        try:
            hook(report_id, phase, info)
        except Exception:  # noqa: BLE001 - observability seam must not kill jobs
            self.app.logger.exception("phase hook failed for report %s", report_id)

    def _run(self, report_id: int) -> None:
        step = self.app.config["SQLITE_PROGRESS_STEP"]
        detail_limit = self.app.config["DETAIL_LIMIT"]
        started = time.perf_counter()
        snapshot_at = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        # Read-only, autocommit-mode connection to the GATEWAY log database.
        conn = open_log_connection()
        summary_5xx: int | None = None
        detail_rows: int | None = None
        abort_exc: QuotaExceeded | None = None
        try:
            # Pin one committed snapshot for both phases. The first read inside
            # this transaction establishes the WAL read mark at query start.
            conn.execute("BEGIN")

            # ---- Phase 1: 5xx total (summary counts toward quota too) ----
            def progress_callback() -> int:
                # Called by SQLite every fixed number of VM instructions.
                # Each call charges exactly one report quota unit (state DB).
                # Returning 1 tells SQLite to abort the query immediately.
                nonlocal abort_exc
                try:
                    self.quota.charge(report_id)
                except QuotaExceeded as exc:
                    abort_exc = exc
                    return 1
                return 0

            conn.set_progress_handler(progress_callback, step)
            summary_5xx = conn.execute(SUMMARY_SQL).fetchone()[0]
            self._emit_phase(report_id, "summary", {"summary_5xx": summary_5xx})

            # ---- Phase 2: recent 5xx requests (detail also charged) ----
            # Same open read transaction -> same snapshot as phase 1 even if
            # the gateway commits backfill rows in between.
            detail = conn.execute(DETAIL_SQL, (detail_limit,)).fetchall()
            detail_rows = len(detail)
            self._emit_phase(report_id, "detail", {"detail_rows": detail_rows})
            conn.set_progress_handler(None, 0)

            # Release the snapshot before finalising bookkeeping.
            conn.execute("COMMIT")

            elapsed_ms = int((time.perf_counter() - started) * 1000)
            # Both phases present -> the report is delivered.
            self.quota.complete_report(
                report_id, elapsed_ms, summary_5xx, detail_rows,
                snapshot_at=snapshot_at,
            )
            self._store_payload(report_id, detail)

        except QuotaExceeded as exc:
            # Defensive: the callback normally converts this into handler
            # abort + OperationalError below.
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._abort(conn)
            self.quota.interrupt_report(
                report_id, elapsed_ms, exc.reason, summary_5xx, detail_rows
            )
        except sqlite3.OperationalError as exc:
            # SQLite surfaces the progress-handler abort as 'interrupted'.
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._abort(conn)
            if str(exc).lower() == "interrupted":
                reason = (abort_exc.reason if abort_exc is not None
                          else self._derive_cap_reason(report_id))
                self.quota.interrupt_report(
                    report_id, elapsed_ms, reason, summary_5xx, detail_rows
                )
            else:
                self.quota.fail_report(report_id, elapsed_ms, f"SQL 错误: {exc}")
        except Exception as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._abort(conn)
            self.quota.fail_report(report_id, elapsed_ms, f"执行失败: {exc!r}")
        finally:
            conn.close()
            with self._threads_lock:
                self.threads.pop(report_id, None)

    def _derive_cap_reason(self, report_id: int) -> str:
        rpt = self.quota.get_report(report_id)
        rnd = self.quota.get_round(rpt["round_id"])
        if rnd["charged"] >= rnd["round_limit"]:
            return f"达到整轮额度上限（{rnd['round_limit']}），中断该报表"
        return f"达到单份报表额度上限（{rnd['report_limit']}），中断该报表"

    @staticmethod
    def _abort(conn: sqlite3.Connection) -> None:
        """Remove the progress handler and end the pinned read transaction."""
        try:
            conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            pass
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    def _store_payload(self, report_id: int, detail_rows) -> None:
        """Persist the delivered detail payload for on-page viewing."""
        payload = [dict(r) for r in detail_rows]
        self.quota.save_payload(
            report_id, json.dumps(payload, ensure_ascii=False),
        )

    def active_count(self) -> int:
        with self._threads_lock:
            return sum(1 for t in self.threads.values() if t.is_alive())
