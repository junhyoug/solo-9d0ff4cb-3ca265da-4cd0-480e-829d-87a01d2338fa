"""End-to-end self test for the gateway quota dashboard.

Runs the real Flask app + real worker threads + real SQLite. Covers:

  1. access-log seeding and 5xx summary/detail correctness
  2. page + JSON API render without errors
  3. a normal report completes only when summary AND detail both finish
  4. per-report limit interrupts a report, charged units are kept
  5. round limit interrupts reports; leftover quota still serves other reports
  6. multiple reports run concurrently inside one round; charge conservation
  7. charge guards both caps directly
  8. form validation
  9. NEW: a report (including one launched through the web POST) completes and
     is charged/saved while the gateway holds an uncommitted backfill write
     transaction on the ORIGINAL log database ("持锁出报")
 10. NEW: a log commit landing BETWEEN the summary and detail phases is not
     seen by the running report (pinned start snapshot); the next report sees
     it ("两次查询之间提交日志")
 11. NEW: upgrading an old single-file volume copies rounds/reports/payloads
     with original ids; a simulated interruption leaves checkpoints and the
     retry resumes instead of duplicating ("升级中断后可重启重试")
 12. NEW: after upgrade, new reports + charges persist across an app restart,
     migrated ids still resolve, and stale 'running' rows are reconciled

Run:  PYTHONPATH=. python scripts/selftest.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app
from app.config import Config
from app.database import get_db
from app.migrate import run_migration
from app.quota import QuotaExceeded

# Small, fast test configuration. No status index -> every scan fires plenty
# of progress callbacks at the 100-instruction fixed step.
TEST_STEP = 100
TEST_ROWS = 60_000
TEST_DETAIL_LIMIT = 50

TERMINAL = {"completed", "interrupted", "failed"}


class TestConfig(Config):
    SQLITE_PROGRESS_STEP = TEST_STEP
    SEED_ROWS = TEST_ROWS
    DETAIL_LIMIT = TEST_DETAIL_LIMIT
    DEFAULT_ROUND_QUOTA = 100_000
    DEFAULT_REPORT_QUOTA = 50_000
    TESTING = True


def wait_status(quota, report_id, targets, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        rpt = quota.get_report(report_id)
        if rpt["status"] in targets:
            return rpt
        time.sleep(0.05)
    raise AssertionError(
        f"report {report_id} did not reach {targets}, "
        f"last state={quota.get_report(report_id)}"
    )


def _insert_backfill(path: str, rows: int, status: int = 500,
                     commit: bool = True) -> sqlite3.Connection:
    """Insert simulated gateway backfill rows.

    Returns the connection; when ``commit=False`` the caller owns the open
    uncommitted write transaction (must rollback/close).
    """
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("BEGIN")
    batch = [
        (f"2026-12-04T12:{i % 60:02d}:{i % 60:02d}", "POST",
         "/api/gateway/backfill", status, 100 + (i % 400), "up-canary")
        for i in range(rows)
    ]
    conn.executemany(
        "INSERT INTO access_log(ts, method, path, status, latency_ms, upstream)"
        " VALUES (?,?,?,?,?,?)",
        batch,
    )
    if commit:
        conn.commit()
    return conn


class QuotaDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.mkdtemp(prefix="gw-selftest-")
        cls.db_path = os.path.join(cls.tmpdir, "test.db")
        cls.state_path = os.path.join(cls.tmpdir, "test-state.db")
        TestConfig.DB_PATH = cls.db_path
        TestConfig.STATE_DB_PATH = cls.state_path
        cls.app = create_app(TestConfig)
        cls.quota = cls.app.extensions["quota"]
        cls.runner = cls.app.extensions["runner"]
        cls.client = cls.app.test_client()

    # ------------------------------------------------------------------ #
    def test_01_seed_data_and_5xx_truth(self):
        with self.app.app_context():
            db = get_db()
            total = db.execute("SELECT count(*) FROM access_log").fetchone()[0]
            fivexx = db.execute(
                "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
            ).fetchone()[0]
            recent = db.execute(
                "SELECT id FROM access_log WHERE status>=500 AND status<600"
                " ORDER BY id DESC LIMIT ?", (TEST_DETAIL_LIMIT,)
            ).fetchall()
        self.assertEqual(total, TEST_ROWS)
        self.assertGreater(fivexx, 0)
        self.assertEqual(len(recent), min(TEST_DETAIL_LIMIT, fivexx))
        self.__class__.expected_5xx = fivexx

    def test_02_page_and_api_render(self):
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("网关".encode(), resp.data)
        resp = self.client.get("/api/round")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertIsNotNone(data["round"])
        self.assertIn("remaining", data)
        resp = self.client.get("/rounds")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("轮次归档".encode(), resp.data)

    def test_03_normal_report_completes_with_both_phases(self):
        rnd = self.quota.get_active_round()
        rpt = self.quota.create_report(rnd["id"])
        self.runner.start(rpt["id"])
        done = wait_status(self.quota, rpt["id"], TERMINAL)
        self.assertEqual(done["status"], "completed",
                         f"unexpected status: {done}")
        # both summary and detail must be present for a delivered report
        self.assertEqual(done["summary_5xx"], self.expected_5xx)
        self.assertEqual(done["detail_rows"], min(TEST_DETAIL_LIMIT, self.expected_5xx))
        # charged quota must be positive (summary scan emits many callbacks)
        self.assertGreater(done["charged"], 0)
        self.assertIsNone(done["interrupt_reason"])
        self.__class__.normal_charged = done["charged"]
        # report detail page renders the payload
        page = self.client.get(f"/reports/{rpt['id']}")
        self.assertEqual(page.status_code, 200)
        self.assertIn("最近 5xx".encode(), page.data)

    def test_04_per_report_limit_interrupts(self):
        # Tiny per-report cap: the very first scan (summary) must be aborted.
        rnd = self.quota.start_round(round_limit=100_000, report_limit=5)
        before_round = rnd["charged"]
        rpt = self.quota.create_report(rnd["id"])
        self.runner.start(rpt["id"])
        done = wait_status(self.quota, rpt["id"], TERMINAL)
        self.assertEqual(done["status"], "interrupted")
        self.assertIn("单份报表额度上限", done["interrupt_reason"])
        # already charged units are retained, never refunded
        self.assertGreater(done["charged"], 0)
        self.assertLessEqual(done["charged"], 5)
        after = self.quota.get_round(rnd["id"])
        self.assertEqual(after["charged"] - before_round, done["charged"])
        # interrupted report produces no report content page payload
        page = self.client.get(f"/reports/{rpt['id']}")
        self.assertEqual(page.status_code, 200)
        self.assertIn("不产出报表".encode(), page.data)

    def test_05_round_limit_blocks_and_leftover_still_usable(self):
        # Report cap generous; round cap small so the first report exhausts it.
        rnd = self.quota.start_round(round_limit=30, report_limit=1_000)
        rpt1 = self.quota.create_report(rnd["id"])
        self.runner.start(rpt1["id"])
        done1 = wait_status(self.quota, rpt1["id"], TERMINAL)
        self.assertEqual(done1["status"], "interrupted")
        self.assertIn("整轮额度上限", done1["interrupt_reason"])
        rnd_after = self.quota.get_round(rnd["id"])
        self.assertEqual(rnd_after["charged"], 30)  # round fully consumed
        # starting another report in an exhausted round is refused
        resp = self.client.post("/reports/run", follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        self.assertIn("额度已用尽".encode(), resp.data)
        # a fresh round restores service; its leftover quota works normally
        new_round = self.quota.start_round(round_limit=100_000, report_limit=50_000)
        rpt2 = self.quota.create_report(new_round["id"])
        self.runner.start(rpt2["id"])
        done2 = wait_status(self.quota, rpt2["id"], TERMINAL)
        self.assertEqual(done2["status"], "completed")
        self.assertEqual(done2["summary_5xx"], self.expected_5xx)

    def test_06_concurrent_reports_share_round_quota(self):
        rnd = self.quota.start_round(round_limit=100_000, report_limit=50_000)
        ids = []
        for _ in range(4):  # four reports launched together -> parallel threads
            rpt = self.quota.create_report(rnd["id"])
            ids.append(rpt["id"])
        for rid in ids:
            self.runner.start(rid)
        results = [
            wait_status(self.quota, rid, TERMINAL, timeout=60)
            for rid in ids
        ]
        statuses = sorted(r["status"] for r in results)
        self.assertTrue(all(s in ("completed", "interrupted") for s in statuses))
        self.assertIn("completed", statuses)  # at least one delivered
        # round-level charged equals the sum of per-report charged units
        snap = self.quota.get_round(rnd["id"])
        self.assertEqual(snap["charged"], sum(r["charged"] for r in results))
        # no report ever charged beyond the per-report cap
        for r in results:
            self.assertLessEqual(r["charged"], rnd["report_limit"])

    def test_07_charge_guards_both_caps_directly(self):
        rnd = self.quota.start_round(round_limit=3, report_limit=10)
        rpt = self.quota.create_report(rnd["id"])
        for _ in range(3):
            self.quota.charge(rpt["id"])  # 1..3 fine
        with self.assertRaises(QuotaExceeded) as ctx:
            self.quota.charge(rpt["id"])  # 4th would cross round cap
        self.assertIn("整轮额度上限", ctx.exception.reason)
        self.assertEqual(ctx.exception.round_charged, 3)

        rnd2 = self.quota.start_round(round_limit=100, report_limit=2)
        rpt2 = self.quota.create_report(rnd2["id"])
        self.quota.charge(rpt2["id"])
        self.quota.charge(rpt2["id"])
        with self.assertRaises(QuotaExceeded) as ctx:
            self.quota.charge(rpt2["id"])
        self.assertIn("单份报表额度上限", ctx.exception.reason)

    def test_08_validation_rejects_bad_limits(self):
        resp = self.client.post(
            "/rounds/start",
            data={"round_limit": "0", "report_limit": "5"},
            follow_redirects=True,
        )
        self.assertIn("正整数".encode(), resp.data)
        resp = self.client.post(
            "/rounds/start",
            data={"round_limit": "10", "report_limit": "50"},
            follow_redirects=True,
        )
        self.assertIn("不能大于整轮额度".encode(), resp.data)

    # ------------------------------------------------------------------ #
    # New scenario 1: report while the gateway holds an uncommitted lock
    # ------------------------------------------------------------------ #
    def test_09_report_completes_while_gateway_write_lock_held(self):
        log_path = self.db_path
        probe = sqlite3.connect(log_path, timeout=10)
        c0 = probe.execute(
            "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
        ).fetchone()[0]
        old_max = probe.execute(
            "SELECT max(id) FROM access_log WHERE status>=500 AND status<600"
        ).fetchone()[0]
        probe.close()

        rnd = self.quota.start_round(round_limit=500_000, report_limit=200_000)

        # Gateway opens a backfill write transaction and NEVER commits it.
        gw = _insert_backfill(log_path, rows=3000, commit=False)
        try:
            # The uncommitted rows must be invisible to other connections...
            visible = sqlite3.connect(log_path, timeout=10).execute(
                "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
            ).fetchone()[0]
            self.assertEqual(visible, c0)

            # ...and the dashboard must still launch + finish reports, including
            # one started through the real web POST route.
            rpt_direct = self.quota.create_report(rnd["id"])
            self.runner.start(rpt_direct["id"])

            resp = self.client.post("/reports/run", follow_redirects=True)
            self.assertEqual(resp.status_code, 200)
            self.assertIn("已启动".encode(), resp.data)
            active = self.quota.get_active_round()
            web_id = max(r["id"] for r in self.quota.list_reports(active["id"]))
            self.assertNotEqual(web_id, rpt_direct["id"])

            d_direct = wait_status(self.quota, rpt_direct["id"], TERMINAL, timeout=60)
            d_web = wait_status(self.quota, web_id, TERMINAL, timeout=60)
            for done in (d_direct, d_web):
                self.assertEqual(done["status"], "completed",
                                 f"lock-held report failed: {done}")
                # Snapshot = committed data only; the held backfill is excluded.
                self.assertEqual(done["summary_5xx"], c0)
                self.assertGreater(done["charged"], 0)
                payload = json.loads(self.quota.get_payload_json(done["id"]))
                self.assertEqual(len(payload), min(TEST_DETAIL_LIMIT, c0))
                self.assertLessEqual(max(row["id"] for row in payload), old_max)

            # Charges landed in the state DB despite the log-DB write lock.
            snap = self.quota.get_round(rnd["id"])
            self.assertEqual(
                snap["charged"],
                sum(self.quota.get_report(i)["charged"]
                    for i in (rpt_direct["id"], web_id)),
            )
        finally:
            gw.rollback()
            gw.close()

        # Rolling the simulated backfill back leaves the committed volume intact.
        after = sqlite3.connect(log_path, timeout=10).execute(
            "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
        ).fetchone()[0]
        self.assertEqual(after, c0)

    # ------------------------------------------------------------------ #
    # New scenario 2: commit between the two query phases -> pinned snapshot
    # ------------------------------------------------------------------ #
    def test_10_commit_between_phases_uses_start_snapshot(self):
        log_path = self.db_path
        probe = sqlite3.connect(log_path, timeout=10)
        c0 = probe.execute(
            "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
        ).fetchone()[0]
        old_max = probe.execute(
            "SELECT max(id) FROM access_log WHERE status>=500 AND status<600"
        ).fetchone()[0]
        probe.close()
        self.assertGreater(c0, 0)

        rnd = self.quota.start_round(round_limit=800_000, report_limit=400_000)
        events: list[tuple[str, dict]] = []
        committed = {"done": False}

        def phase_hook(report_id: int, phase: str, info: dict) -> None:
            events.append((phase, dict(info)))
            if phase == "summary" and not committed["done"]:
                committed["done"] = True
                # Gateway commits a fresh 200-row 5xx backfill RIGHT NOW,
                # between phase 1 (summary) and phase 2 (detail).
                c = _insert_backfill(log_path, rows=200, commit=True)
                c.close()

        old_hook = self.runner.phase_hook
        self.runner.phase_hook = phase_hook
        try:
            rpt = self.quota.create_report(rnd["id"])
            self.runner.start(rpt["id"])
            done = wait_status(self.quota, rpt["id"], TERMINAL, timeout=60)
        finally:
            self.runner.phase_hook = old_hook

        self.assertEqual(done["status"], "completed", f"report failed: {done}")
        self.assertTrue(any(p == "summary" for p, _ in events))
        self.assertTrue(any(p == "detail" for p, _ in events))
        # The running report keeps the start-of-query snapshot for BOTH phases.
        self.assertEqual(events[0][1]["summary_5xx"], c0)
        self.assertEqual(done["summary_5xx"], c0)
        self.assertEqual(done["detail_rows"], min(TEST_DETAIL_LIMIT, c0))
        payload = json.loads(self.quota.get_payload_json(rpt["id"]))
        self.assertEqual(len(payload), min(TEST_DETAIL_LIMIT, c0))
        self.assertTrue(all(row["id"] <= old_max for row in payload),
                        "inter-phase committed rows leaked into the old snapshot")

        # A brand-new report starts after the commit -> it must see the +200.
        rpt2 = self.quota.create_report(rnd["id"])
        self.runner.start(rpt2["id"])
        done2 = wait_status(self.quota, rpt2["id"], TERMINAL, timeout=60)
        self.assertEqual(done2["status"], "completed", f"second report failed: {done2}")
        self.assertEqual(done2["summary_5xx"], c0 + 200)
        payload2 = json.loads(self.quota.get_payload_json(rpt2["id"]))
        self.assertGreater(max(row["id"] for row in payload2), old_max)


class MigrationUpgradeTests(unittest.TestCase):
    """Old single-file volume -> split state DB upgrade, crash retry, restart."""

    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.mkdtemp(prefix="gw-migrate-")
        cls.legacy_db = os.path.join(cls.tmpdir, "gateway.db")
        cls.state_db = os.path.join(cls.tmpdir, "dashboard.db")
        cls._build_legacy_volume(cls.legacy_db)

    @staticmethod
    def _build_legacy_volume(path: str) -> None:
        """Create a volume shaped like the pre-split release with real history."""
        con = sqlite3.connect(path)
        con.executescript(
            """
            CREATE TABLE access_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
                method TEXT NOT NULL, path TEXT NOT NULL, status INTEGER NOT NULL,
                latency_ms INTEGER NOT NULL, upstream TEXT NOT NULL);
            CREATE TABLE round_quota (
                id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT NOT NULL,
                round_limit INTEGER NOT NULL, report_limit INTEGER NOT NULL,
                charged INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 1);
            CREATE TABLE report_run (
                id INTEGER PRIMARY KEY AUTOINCREMENT, round_id INTEGER NOT NULL,
                started_at TEXT NOT NULL, finished_at TEXT, status TEXT NOT NULL,
                charged INTEGER NOT NULL DEFAULT 0, elapsed_ms INTEGER,
                interrupt_reason TEXT, summary_5xx INTEGER, detail_rows INTEGER);
            CREATE INDEX idx_report_round ON report_run(round_id);
            CREATE TABLE report_payload (
                report_id INTEGER PRIMARY KEY REFERENCES report_run(id),
                detail_json TEXT NOT NULL, created_at TEXT NOT NULL);
            """
        )
        # 1000 log rows, exactly 50 of them 5xx (every 20th).
        log_rows = [
            (f"2026-12-01T00:{i % 60:02d}:00", "GET", "/api/gateway/routes",
             500 if i % 20 == 0 else 200, 10 + i % 400, "up-1")
            for i in range(1000)
        ]
        con.executemany(
            "INSERT INTO access_log(ts,method,path,status,latency_ms,upstream)"
            " VALUES (?,?,?,?,?,?)", log_rows)
        con.execute(
            "INSERT INTO round_quota(id,started_at,round_limit,report_limit,charged,active)"
            " VALUES (1,'2026-12-04T03:04:41.941709+00:00',20000,8000,20000,0)")
        con.execute(
            "INSERT INTO round_quota(id,started_at,round_limit,report_limit,charged,active)"
            " VALUES (2,'2026-12-04T03:10:09.101165+00:00',50000,20000,9485,1)")
        con.execute(
            "INSERT INTO report_run(id,round_id,started_at,finished_at,status,charged,"
            "elapsed_ms,interrupt_reason,summary_5xx,detail_rows)"
            " VALUES (1,1,'2026-12-04T03:04:57','2026-12-04T03:05:03','interrupted',"
            "6656,4068,'达到整轮额度上限（20000），中断该报表',NULL,NULL)")
        con.execute(
            "INSERT INTO report_run(id,round_id,started_at,finished_at,status,charged,"
            "elapsed_ms,interrupt_reason,summary_5xx,detail_rows)"
            " VALUES (2,2,'2026-12-04T03:10:09','2026-12-04T03:10:11','completed',"
            "9485,2223,NULL,50,50)")
        con.execute(
            "INSERT INTO report_run(id,round_id,started_at,finished_at,status,charged,"
            "elapsed_ms,interrupt_reason,summary_5xx,detail_rows)"
            " VALUES (3,2,'2026-12-04T03:05:31','2026-12-04T03:05:31','interrupted',"
            "3000,459,'达到单份报表额度上限（3000），中断该报表',NULL,NULL)")
        payload = json.dumps([{
            "id": 999, "ts": "2026-12-01T00:00:00", "method": "GET",
            "path": "/api/gateway/routes", "status": 500,
            "latency_ms": 10, "upstream": "up-1",
        }], ensure_ascii=False)
        con.execute(
            "INSERT INTO report_payload(report_id,detail_json,created_at)"
            " VALUES (2,?,'2026-12-04T03:10:11')", (payload,))
        con.commit()
        con.close()

    def _mig_config(self):
        class MigConfig(Config):
            DB_PATH = self.legacy_db
            STATE_DB_PATH = self.state_db
            SEED_ROWS = 1000  # legacy log already holds 1000 rows -> no reseed
            SQLITE_PROGRESS_STEP = TEST_STEP
            DETAIL_LIMIT = TEST_DETAIL_LIMIT
            DEFAULT_ROUND_QUOTA = 100_000
            DEFAULT_REPORT_QUOTA = 50_000
            TESTING = True
        return MigConfig

    def test_01_interrupted_upgrade_resumes_and_preserves_ids(self):
        hook_stages: list[str] = []

        def crash_hook(stage: str, ctx: dict) -> None:
            hook_stages.append(stage)
            # Simulate the process being killed right after the report_run
            # table stage committed but before payloads + final done marker.
            if stage == "table" and ctx.get("table") == "report_run":
                raise RuntimeError("simulated upgrade interruption")

        with self.assertRaises(RuntimeError):
            run_migration(self.legacy_db, self.state_db, stage_hook=crash_hook)

        # The interrupted attempt left a running marker + per-table checkpoints.
        st = sqlite3.connect(self.state_db)
        st.row_factory = sqlite3.Row
        marker = st.execute("SELECT status, attempts FROM migration_state WHERE id=1").fetchone()
        self.assertEqual(marker["status"], "running")
        checkpoints = {r[0] for r in st.execute(
            "SELECT table_name FROM migration_checkpoint")}
        self.assertIn("round_quota", checkpoints)
        self.assertIn("report_run", checkpoints)
        self.assertNotIn("report_payload", checkpoints)
        # Committed stages are already visible with original ids.
        self.assertEqual(st.execute("SELECT count(*) FROM round_quota").fetchone()[0], 2)
        self.assertEqual(st.execute("SELECT count(*) FROM report_run").fetchone()[0], 3)
        st.close()

        # Restart / retry: the entrypoint runs the same upgrade again.
        result = run_migration(self.legacy_db, self.state_db)
        self.assertEqual(result["status"], "done")
        self.assertEqual(
            (result["rounds_copied"], result["reports_copied"],
             result["payloads_copied"]),
            (2, 3, 1),
        )

        # Original numbers + real charged amounts are preserved verbatim.
        st = sqlite3.connect(self.state_db)
        st.row_factory = sqlite3.Row
        self.assertEqual(tuple(st.execute(
            "SELECT charged, active FROM round_quota WHERE id=1").fetchone()),
            (20000, 0))
        self.assertEqual(tuple(st.execute(
            "SELECT charged, active FROM round_quota WHERE id=2").fetchone()),
            (9485, 1))
        rep2 = st.execute(
            "SELECT status, charged, summary_5xx, detail_rows FROM report_run WHERE id=2"
        ).fetchone()
        self.assertEqual(tuple(rep2), ("completed", 9485, 50, 50))
        self.assertEqual(st.execute(
            "SELECT charged FROM report_run WHERE id=1").fetchone()[0], 6656)
        payload = json.loads(st.execute(
            "SELECT detail_json FROM report_payload WHERE report_id=2").fetchone()[0])
        self.assertEqual(payload[0]["id"], 999)
        # AUTOINCREMENT sequence continues after the preserved max id.
        seq = st.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='report_run'").fetchone()[0]
        self.assertEqual(seq, 3)
        st.close()

        # A third run is a pure no-op (restart of the upgraded app).
        again = run_migration(self.legacy_db, self.state_db)
        self.assertEqual(again["status"], "done")
        self.assertIn("already migrated", again["detail"])

    def test_02_app_serves_history_and_new_reports_survive_restart(self):
        MigConfig = self._mig_config()
        app = create_app(MigConfig)
        quota = app.extensions["quota"]
        runner = app.extensions["runner"]
        client = app.test_client()

        # Migrated rounds/reports are queryable by their original ids...
        self.assertEqual(quota.get_round(1)["charged"], 20000)
        self.assertEqual(quota.get_round(2)["active"], 1)
        self.assertEqual(quota.get_report(1)["charged"], 6656)
        self.assertIn("单份", quota.get_report(3)["interrupt_reason"])
        self.assertEqual(json.loads(quota.get_payload_json(2))[0]["id"], 999)
        rounds = quota.list_rounds()
        self.assertEqual([r["id"] for r in rounds], [2, 1])  # newest first
        # Round #2 owns migrated reports #2 (completed) and #3 (interrupted).
        self.assertEqual(rounds[0]["report_count"], 2)
        self.assertEqual(rounds[0]["completed_count"], 1)
        self.assertEqual(rounds[1]["report_count"], 1)
        self.assertEqual(rounds[1]["completed_count"], 0)

        # ...and the original web pages render them at the old numbers.
        self.assertEqual(client.get("/").status_code, 200)
        home = client.get("/")
        self.assertIn("旧数据卷已升级".encode(), home.data)
        archive = client.get("/rounds")
        self.assertEqual(archive.status_code, 200)
        self.assertIn(b"#1", archive.data)
        self.assertIn(b"#2", archive.data)
        round_page = client.get("/rounds/1/reports")
        self.assertEqual(round_page.status_code, 200)
        self.assertIn("6656".encode(), round_page.data)
        report_page = client.get("/reports/2")
        self.assertEqual(report_page.status_code, 200)
        self.assertIn("999".encode(), report_page.data)

        # A NEW report in the migrated active round continues id numbering.
        rnd = quota.get_active_round()
        self.assertEqual(rnd["id"], 2)
        new_rpt = quota.create_report(rnd["id"])
        self.assertEqual(new_rpt["id"], 4)  # after legacy max report id 3
        runner.start(new_rpt["id"])
        done = wait_status(quota, new_rpt["id"], TERMINAL, timeout=60)
        self.assertEqual(done["status"], "completed", f"new report failed: {done}")
        self.assertEqual(done["summary_5xx"], 50)  # 50 5xx rows in legacy log
        self.assertGreater(done["charged"], 0)
        new_charged = done["charged"]
        self.assertIsNotNone(quota.get_payload_json(4))

        # Simulate a report left running by a process that died at restart.
        st = sqlite3.connect(self.state_db)
        st.execute(
            "INSERT INTO report_run(round_id, started_at, status, charged)"
            " VALUES (2, '2026-12-04T12:00:00+00:00', 'running', 123)")
        st.commit()
        st.close()

        # Restart the application against the same persisted volume.
        app2 = create_app(MigConfig)
        q2 = app2.extensions["quota"]
        self.assertEqual(q2.get_round(1)["charged"], 20000)      # old history
        self.assertEqual(q2.get_round(2)["charged"], 9485 + new_charged)  # charges durable
        self.assertEqual(q2.get_report(2)["status"], "completed")
        self.assertEqual(q2.get_report(4)["status"], "completed")
        self.assertEqual(q2.get_report(4)["charged"], new_charged)
        self.assertIsNotNone(q2.get_payload_json(4))
        stale = q2.get_report(5)
        self.assertEqual(stale["status"], "interrupted")
        self.assertEqual(stale["charged"], 123)
        self.assertIn("重启", stale["interrupt_reason"])

        # The restarted web app still serves every original and new report.
        client2 = app2.test_client()
        self.assertEqual(client2.get("/reports/4").status_code, 200)
        self.assertEqual(client2.get("/rounds/2/reports").status_code, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
