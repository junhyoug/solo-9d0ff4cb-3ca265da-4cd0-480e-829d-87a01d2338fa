"""Simulate the gateway backfilling access logs into the ORIGINAL SQLite DB.

It opens ``APP_DB_PATH`` (default /data/gateway.db), inserts a batch of
(demo) access-log rows inside ONE write transaction and keeps that transaction
open (uncommitted) for ``--hold`` seconds — reproducing the scenario where the
gateway's log write transaction has not committed while the dashboard keeps
serving 5xx reports.

While the transaction is open, other connections still see the last COMMITTED
snapshot (WAL readers are not blocked), and the dashboard's quota state lives
in a separate database so charging/results are unaffected by the held write
lock.

By default the inserted rows are ROLLED BACK when the hold ends (the demo
does not pollute the volume). Pass ``--commit`` to actually commit the
backfill (then freshly started reports will include the new rows).

Examples:
    # hold an uncommitted backfill for 120s (run in another shell while testing)
    python scripts/gateway_backfill_sim.py --rows 5000 --hold 120

    # commit the backfill immediately and exit
    python scripts/gateway_backfill_sim.py --rows 200 --hold 0 --commit
"""
from __future__ import annotations

import argparse
import os
import signal
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import Config

STOP = False


def _handle_signal(signum, frame):  # noqa: ANN001
    global STOP
    STOP = True
    print(f"\n[gateway-sim] received signal {signum}; finishing up ...", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="Gateway access-log backfill lock simulator")
    ap.add_argument("--db", default=os.environ.get("APP_DB_PATH", Config.DB_PATH))
    ap.add_argument("--rows", type=int, default=5000,
                    help="number of backfilled rows (default 5000)")
    ap.add_argument("--hold", type=float, default=120.0,
                    help="seconds to keep the write transaction uncommitted (default 120)")
    ap.add_argument("--commit", action="store_true",
                    help="commit the backfill at the end instead of rolling back")
    ap.add_argument("--status", type=int, default=500,
                    help="HTTP status for the simulated rows (default 500 -> 5xx)")
    args = ap.parse_args()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    print(f"[gateway-sim] db={args.db} rows={args.rows} hold={args.hold}s "
          f"commit={args.commit} status={args.status}", flush=True)

    # Separate reader to report the committed truth (the dashboard's view).
    reader = sqlite3.connect(args.db, timeout=30)
    reader.execute("PRAGMA busy_timeout=30000")
    committed_before = reader.execute(
        "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
    ).fetchone()[0]
    total_before = reader.execute("SELECT count(*) FROM access_log").fetchone()[0]
    print(f"[gateway-sim] committed before: total={total_before} 5xx={committed_before}",
          flush=True)
    reader.close()

    gw = sqlite3.connect(args.db, timeout=30, check_same_thread=False)
    gw.execute("PRAGMA busy_timeout=30000")
    gw.execute("BEGIN")
    base = datetime.now(timezone.utc)
    paths = ["/api/gateway/routes", "/api/orders", "/api/payments",
             "/api/search", "/api/inventory/check"]
    batch = []
    for i in range(args.rows):
        ts = (base - timedelta(milliseconds=i * 137)).isoformat(timespec="seconds")
        batch.append((ts, "POST", paths[i % len(paths)], args.status,
                      100 + (i % 400), "up-canary"))
    gw.executemany(
        "INSERT INTO access_log(ts, method, path, status, latency_ms, upstream)"
        " VALUES (?,?,?,?,?,?)",
        batch,
    )
    print(f"[gateway-sim] inserted {args.rows} rows in an UNCOMMITTED transaction "
          f"at {datetime.now(timezone.utc).isoformat(timespec='seconds')}", flush=True)
    print("[gateway-sim] write lock held; dashboard reports should still run and "
          "charge against committed data ...", flush=True)

    deadline = time.time() + max(0.0, args.hold)
    while time.time() < deadline and not STOP:
        time.sleep(0.2)

    if args.commit and not STOP:
        gw.commit()
        print("[gateway-sim] transaction COMMITTED; new reports will see the rows.",
              flush=True)
    else:
        gw.rollback()
        print("[gateway-sim] transaction ROLLED BACK; the volume is unchanged.",
              flush=True)
    gw.close()

    reader = sqlite3.connect(args.db, timeout=30)
    committed_after = reader.execute(
        "SELECT count(*) FROM access_log WHERE status>=500 AND status<600"
    ).fetchone()[0]
    total_after = reader.execute("SELECT count(*) FROM access_log").fetchone()[0]
    reader.close()
    print(f"[gateway-sim] committed after: total={total_after} 5xx={committed_after}",
          flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
