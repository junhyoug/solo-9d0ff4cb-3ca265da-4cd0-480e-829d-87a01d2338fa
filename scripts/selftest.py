"""End-to-end self test for the gateway quota dashboard.

Runs the real Flask app + real worker threads against a throwaway SQLite
database. Covers:

 1. access-log seeding and 5xx summary/detail correctness
 2. a normal report completes only when summary AND detail both finish
 3. per-report limit interrupts a report, charged units are kept
 4. round limit interrupts reports; leftover quota still serves other reports
 5. multiple reports run concurrently inside one round
 6. page + JSON API render without errors

Run:  PYTHONPATH=. python scripts/selftest.py
"""
from __future__ import annotations

import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app
from app.config import Config
from app.database import get_db
from app.quota import QuotaExceeded

# Small, fast test configuration. No status index -> every scan fires plenty
# of progress callbacks at the 100-instruction fixed step.
TEST_STEP = 100
TEST_ROWS = 60_000
TEST_DETAIL_LIMIT = 50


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


class QuotaDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.mkdtemp(prefix="gw-selftest-")
        cls.db_path = os.path.join(cls.tmpdir, "test.db")
        TestConfig.DB_PATH = cls.db_path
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

    def test_03_normal_report_completes_with_both_phases(self):
        rnd = self.quota.get_active_round()
        rpt = self.quota.create_report(rnd["id"])
        self.runner.start(rpt["id"])
        done = wait_status(self.quota, rpt["id"], {"completed", "interrupted", "failed"})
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
        done = wait_status(self.quota, rpt["id"], {"completed", "interrupted", "failed"})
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
        done1 = wait_status(self.quota, rpt1["id"], {"completed", "interrupted", "failed"})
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
        done2 = wait_status(self.quota, rpt2["id"], {"completed", "interrupted", "failed"})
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
            wait_status(self.quota, rid,
                        {"completed", "interrupted", "failed"}, timeout=60)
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
