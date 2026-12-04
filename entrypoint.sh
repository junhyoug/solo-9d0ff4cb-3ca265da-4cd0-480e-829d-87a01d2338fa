#!/bin/sh
# Container entrypoint: upgrade an old volume if needed, ensure demo data,
# then exec the web server. The upgrade is checkpointed/restart-safe: if it
# fails (or the container is killed mid-upgrade), the container restart policy
# re-runs this entrypoint and the migration resumes.
set -e

DB_PATH="${APP_DB_PATH:-/data/gateway.db}"
STATE_PATH="${APP_STATE_DB_PATH:-$(dirname "$DB_PATH")/dashboard.db}"
export APP_DB_PATH="$DB_PATH"
export APP_STATE_DB_PATH="$STATE_PATH"

echo "[entrypoint] log database  path: $DB_PATH"
echo "[entrypoint] state database path: $STATE_PATH"

python scripts/upgrade_volume.py "$DB_PATH" "$STATE_PATH"
python scripts/seed_db.py "${SEED_ROWS:-300000}"

exec gunicorn \
  --config gunicorn.conf.py \
  wsgi:app
