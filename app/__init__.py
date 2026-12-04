"""Flask application factory for the gateway 5xx quota dashboard."""
from __future__ import annotations

from flask import Flask

from .config import Config, resolve_state_db_path
from .database import close_db, get_db, init_log_db, init_state_db, seed_access_log
from .migrate import run_migration
from .quota import QuotaManager
from .runner import ReportRunner


def create_app(config_object: type[Config] = Config) -> Flask:
    app = Flask(__name__)
    app.config.from_object(config_object)
    app.secret_key = "gateway-quota-dashboard-local"

    log_path = app.config["DB_PATH"]
    state_path = resolve_state_db_path(app.config)
    app.config["STATE_DB_PATH"] = state_path  # normalise resolved absolute path

    # 1) Gateway access-log database: schema for the original log library.
    init_log_db(log_path)
    inserted = seed_access_log(log_path, app.config["SEED_ROWS"])
    if inserted:
        app.logger.info("seeded access_log with %s rows", inserted)

    # 2) Dashboard state database + crash-safe upgrade of an old single-file
    #    volume (legacy quota tables in gateway.db -> state db, ids preserved).
    init_state_db(state_path)
    if app.config.get("MIGRATE_LEGACY", True):
        migration = run_migration(log_path, state_path, logger=app.logger)
        app.logger.info("legacy volume migration: %s", migration)
        app.extensions["migration"] = migration
    else:
        app.extensions["migration"] = None

    quota = QuotaManager(app)
    runner = ReportRunner(app, quota)
    app.extensions["quota"] = quota
    app.extensions["runner"] = runner

    # 3) Boot reconciliation + make sure an active round exists.
    with app.app_context():
        stale = quota.reconcile_stale_running()
        if stale:
            app.logger.warning("reconciled %s stale running report(s) at boot", stale)
        if quota.get_active_round() is None:
            quota.start_round(
                app.config["DEFAULT_ROUND_QUOTA"],
                app.config["DEFAULT_REPORT_QUOTA"],
            )

    app.teardown_appcontext(close_db)

    from .routes import bp
    app.register_blueprint(bp)

    return app
