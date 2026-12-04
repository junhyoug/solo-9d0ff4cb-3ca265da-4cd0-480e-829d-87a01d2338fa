"""HTTP routes for the quota dashboard."""
from __future__ import annotations

import json

from flask import (
    Blueprint,
    current_app,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

bp = Blueprint("dashboard", __name__)


def _quota():
    return current_app.extensions["quota"]


def _runner():
    return current_app.extensions["runner"]


def _migration():
    return current_app.extensions.get("migration")


def _parse_positive_int(form, key: str, label: str) -> int:
    raw = form.get(key, "").strip()
    if not raw.isdigit() or int(raw) <= 0:
        raise ValueError(f"{label}必须是正整数")
    return int(raw)


@bp.route("/", methods=["GET"])
def index():
    quota = _quota()
    rnd = quota.get_active_round()
    reports = quota.list_reports(rnd["id"]) if rnd else []
    remaining = None
    if rnd:
        remaining = max(0, rnd["round_limit"] - rnd["charged"])
    migration = quota.migration_info()
    return render_template(
        "index.html",
        rnd=rnd,
        reports=reports,
        remaining=remaining,
        active_jobs=_runner().active_count(),
        default_round=current_app.config["DEFAULT_ROUND_QUOTA"],
        default_report=current_app.config["DEFAULT_REPORT_QUOTA"],
        step=current_app.config["SQLITE_PROGRESS_STEP"],
        detail_limit=current_app.config["DETAIL_LIMIT"],
        migration=migration,
    )


@bp.route("/rounds/start", methods=["POST"])
def start_round():
    try:
        round_limit = _parse_positive_int(request.form, "round_limit", "整轮额度")
        report_limit = _parse_positive_int(request.form, "report_limit", "单份报表额度")
        if report_limit > round_limit:
            raise ValueError("单份报表额度不能大于整轮额度")
        rnd = _quota().start_round(round_limit, report_limit)
        flash(f"已开启新一轮：整轮 {rnd['round_limit']}，单份 {rnd['report_limit']}", "ok")
    except ValueError as exc:
        flash(str(exc), "err")
    return redirect(url_for("dashboard.index"))


@bp.route("/reports/run", methods=["POST"])
def run_report():
    """Kick off one report. The browser can fire this repeatedly / in parallel."""
    quota = _quota()
    rnd = quota.get_active_round()
    if rnd is None:
        flash("没有进行中的轮次，请先开启一轮", "err")
        return redirect(url_for("dashboard.index"))
    if rnd["charged"] >= rnd["round_limit"]:
        flash("本轮额度已用尽，无法再启动报表", "err")
        return redirect(url_for("dashboard.index"))
    try:
        rpt = quota.create_report(rnd["id"])
        _runner().start(rpt["id"])
        flash(f"报表 #{rpt['id']} 已启动", "ok")
    except (RuntimeError, LookupError) as exc:
        flash(str(exc), "err")
    return redirect(url_for("dashboard.index"))


@bp.route("/rounds", methods=["GET"])
def list_rounds():
    """Archive of every round, including rounds imported from the old volume."""
    quota = _quota()
    rounds = quota.list_rounds()
    migration = quota.migration_info()
    return render_template("rounds.html", rounds=rounds, migration=migration)


@bp.route("/rounds/<int:round_id>/reports")
def round_reports(round_id: int):
    quota = _quota()
    rnd = quota.get_round(round_id)
    if rnd is None:
        flash("轮次不存在", "err")
        return redirect(url_for("dashboard.list_rounds"))
    reports = quota.list_reports(round_id)
    return render_template(
        "round.html", rnd=rnd, reports=reports,
        remaining=max(0, rnd["round_limit"] - rnd["charged"]),
    )


@bp.route("/reports/<int:report_id>")
def report_detail(report_id: int):
    quota = _quota()
    rpt = quota.get_report(report_id)
    if rpt is None:
        flash("报表不存在", "err")
        return redirect(url_for("dashboard.index"))
    rnd = quota.get_round(rpt["round_id"])
    payload = []
    detail_json = quota.get_payload_json(report_id)
    if detail_json:
        payload = json.loads(detail_json)
    return render_template("report.html", rpt=rpt, rnd=rnd, payload=payload)


# ----------------------------- JSON API ----------------------------------- #
@bp.route("/api/round")
def api_round():
    """Polled by the page while reports are running."""
    quota = _quota()
    rnd = quota.get_active_round()
    if rnd is None:
        return jsonify({"round": None, "reports": [], "active_jobs": 0})
    reports = quota.list_reports(rnd["id"])
    return jsonify({
        "round": rnd,
        "remaining": max(0, rnd["round_limit"] - rnd["charged"]),
        "reports": reports,
        "active_jobs": _runner().active_count(),
    })


@bp.route("/api/reports/<int:report_id>")
def api_report(report_id: int):
    rpt = _quota().get_report(report_id)
    if rpt is None:
        return jsonify({"error": "not found"}), 404
    return jsonify(rpt)


@bp.route("/api/rounds")
def api_rounds():
    return jsonify({"rounds": _quota().list_rounds()})


@bp.route("/api/migration")
def api_migration():
    info = _quota().migration_info()
    return jsonify({"migration": info, "ran": _migration()})
