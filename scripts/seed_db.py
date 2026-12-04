"""Standalone seed script: (re)build the demo access-log database.

Usage (inside container or locally with PYTHONPATH set):
    python scripts/seed_db.py [ROWS]
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import Config
from app.database import init_db, seed_access_log


def main() -> None:
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else Config.SEED_ROWS
    path = os.environ.get("APP_DB_PATH", Config.DB_PATH)
    print(f"[seed] db={path} rows={rows}")
    init_db(path)
    inserted = seed_access_log(path, rows)
    if inserted:
        print(f"[seed] inserted {inserted} access_log rows")
    else:
        print("[seed] access_log already populated, nothing inserted")


if __name__ == "__main__":
    main()
