"""Upgrade an old gateway data volume to the split state-database layout.

Called by the container entrypoint before the web server starts (and safe to
run manually / repeatedly). Reads the legacy quota tables from the original
gateway SQLite database (``APP_DB_PATH``, default /data/gateway.db) and copies
them into the dashboard state database (``APP_STATE_DB_PATH``, default
``<dir of APP_DB_PATH>/dashboard.db``), preserving every original id.

The upgrade is checkpointed per table and atomic per stage; if the process is
killed mid-upgrade, just run this script again (or restart the container) and
it resumes. Exit code is non-zero on failure so ``entrypoint.sh`` (set -e)
stops and Docker restarts the container for another retry.

Usage:
    python scripts/upgrade_volume.py [LOG_DB_PATH] [STATE_DB_PATH]
"""
import os
import sys
import logging

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import Config, resolve_state_db_path
from app.database import init_state_db
from app.migrate import run_migration


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="[upgrade] %(levelname)s %(message)s",
    )
    logger = logging.getLogger("upgrade")

    log_path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get(
        "APP_DB_PATH", Config.DB_PATH)
    state_path = sys.argv[2] if len(sys.argv) > 2 else resolve_state_db_path(
        {"DB_PATH": log_path, "STATE_DB_PATH": os.environ.get("APP_STATE_DB_PATH", "")}
    )

    print(f"[upgrade] legacy log db : {log_path}")
    print(f"[upgrade] dashboard db  : {state_path}")

    try:
        init_state_db(state_path)
        result = run_migration(log_path, state_path, logger=logger)
    except Exception as exc:  # noqa: BLE001 - report + non-zero exit for retry
        print(f"[upgrade] FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        print("[upgrade] upgrade is restart-safe; re-run this script or restart "
              "the container to retry.", file=sys.stderr)
        return 1

    print(f"[upgrade] result: {result['status']} "
          f"rounds={result['rounds_copied']} reports={result['reports_copied']} "
          f"payloads={result['payloads_copied']} resumed={result['resumed']} "
          f"detail={result['detail']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
