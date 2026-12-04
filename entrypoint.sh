#!/bin/sh
# Container entrypoint: ensure the database schema + demo data exist, then exec.
set -e

echo "[entrypoint] database path: ${APP_DB_PATH:-/data/gateway.db}"
python scripts/seed_db.py "${SEED_ROWS:-300000}"

exec gunicorn \
  --config gunicorn.conf.py \
  wsgi:app
