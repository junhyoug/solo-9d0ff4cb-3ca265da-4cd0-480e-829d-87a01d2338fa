"""Report execution: summary (5xx total) + detail (recent 5xx requests).

A report only counts as delivered when BOTH phases finish. If the SQLite
progress handler aborts either phase because the next charge would exceed the
per-report or round cap, the report is marked interrupted, the units already
charged stay consumed, and the remaining reports keep using the leftover quota.
"""
from __future__ import annotations

import sqlite3
import threading
import time

from .database import open_worker_db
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

    def _run(self, report_id: int) -> None:
        step = self.app.config["SQLITE_PROGRESS_STEP"]
        detail_limit = self.app.config["DETAIL_LIMIT"]
        started = time.perf_counter()
        conn = open_worker_db()
        summary_5xx: int | None = None
        detail_rows: int | None = None
        try:
            # ---- Phase 1: 5xx total (summary counts toward quota too) ----
            def progress_callback() -> int:
                # Called by SQLite every fixed number of VM instructions.
                # Each call charges exactly one report quota unit. Returning
                # 1 tells SQLite to abort the query immediately.
                try:
                    self.quota.charge(report_id)
                except QuotaExceeded:
                    return 1
                return 0

            conn.set_progress_handler(progress_callback, step)
            summary_5xx = conn.execute(SUMMARY_SQL).fetchone()[0]

            # ---- Phase 2: recent 5xx requests (detail also charged) ----
            detail = conn.execute(DETAIL_SQL, (detail_limit,)).fetchall()
            detail_rows = len(detail)
            conn.set_progress_handler(None, 0)

            elapsed_ms = int((time.perf_counter() - started) * 1000)
            # Both phases present -> the report is delivered.
            self.quota.complete_report(
                report_id, elapsed_ms, summary_5xx, detail_rows
            )
            self._store_payload(report_id, detail)

        except QuotaExceeded as exc:
            # The next charge would have crossed a cap; the query was aborted.
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._deregister_handler(conn)
            self.quota.interrupt_report(
                report_id, elapsed_ms, exc.reason, summary_5xx, detail_rows
            )
        except sqlite3.OperationalError as exc:
            # SQLite surfaces the progress-handler abort as 'interrupted'.
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._deregister_handler(conn)
            if str(exc).lower() == "interrupted":
                rpt = self.quota.get_report(report_id)
                rnd = self.quota.get_round(rpt["round_id"])
                if rnd["charged"] >= rnd["round_limit"]:
                    reason = f"达到整轮额度上限（{rnd['round_limit']}），中断该报表"
                else:
                    reason = (
                        f"达到单份报表额度上限（{rnd['report_limit']}），中断该报表"
                    )
                self.quota.interrupt_report(
                    report_id, elapsed_ms, reason, summary_5xx, detail_rows
                )
            else:
                self.quota.fail_report(report_id, elapsed_ms, f"SQL 错误: {exc}")
        except Exception as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            self._deregister_handler(conn)
            self.quota.fail_report(report_id, elapsed_ms, f"执行失败: {exc!r}")
        finally:
            conn.close()
            with self._threads_lock:
                self.threads.pop(report_id, None)

    @staticmethod
    def _deregister_handler(conn: sqlite3.Connection) -> None:
        try:
            conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            pass

    def _store_payload(self, report_id: int, detail_rows) -> None:
        """Persist the delivered detail payload for on-page viewing."""
        import json
        from datetime import datetime, timezone

        payload = [dict(r) for r in detail_rows]
        conn = open_worker_db()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO report_payload(report_id, detail_json, created_at)"
                " VALUES (?,?,?)",
                (report_id, json.dumps(payload, ensure_ascii=False),
                 datetime.now(timezone.utc).isoformat(timespec="seconds")),
            )
            conn.commit()
        finally:
            conn.close()

    def active_count(self) -> int:
        with self._threads_lock:
            return sum(1 for t in self.threads.values() if t.is_alive())
