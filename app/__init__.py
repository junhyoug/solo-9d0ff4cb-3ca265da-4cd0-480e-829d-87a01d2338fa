"""Flask application factory for the gateway 5xx quota dashboard."""
from __future__ import annotations

from flask import Flask

from .config import Config
from .database import close_db, get_db, init_db, seed_access_log
from .quota import QuotaManager
from .runner import ReportRunner


def create_app(config_object: type[Config] = Config) -> Flask:
    app = Flask(__name__)
    app.config.from_object(config_object)
    app.secret_key = "gateway-quota-dashboard-local"

    # Prepare the access log + quota tables (idempotent).
    init_db(app.config["DB_PATH"])
    inserted = seed_access_log(app.config["DB_PATH"], app.config["SEED_ROWS"])
    if inserted:
        app.logger.info("seeded access_log with %s rows", inserted)

    quota = QuotaManager(app)
    runner = ReportRunner(app, quota)
    app.extensions["quota"] = quota
    app.extensions["runner"] = runner

    # Make sure an active round exists for first use.
    with app.app_context():
        if quota.get_active_round() is None:
            quota.start_round(
                app.config["DEFAULT_ROUND_QUOTA"],
                app.config["DEFAULT_REPORT_QUOTA"],
            )

    app.teardown_appcontext(close_db)

    from .routes import bp
    app.register_blueprint(bp)

    return app
