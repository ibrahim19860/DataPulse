"""Data Pipeline Health Monitor — Flask entry point.

Presentation layer: HTML dashboard routes (/...)
BackendAPI:         JSON REST endpoints (/api/...)
Both call the same application-layer services in monitor/.

Run:  python app.py        then open http://127.0.0.1:5000
"""
from __future__ import annotations

import os

from datetime import datetime, timezone

from flask import Flask, Response, abort, flash, jsonify, redirect, render_template, request, url_for
from werkzeug.utils import secure_filename

from monitor import (AlertService, Database, EmailNotifier, FlowMonitor, FolderWatcher, HealthCheckService,
                     PipelineManager, Settings, SettingsError, ValidationError, load_env)
from monitor.checks import CHECK_REGISTRY
from monitor.charts import overview, stage_series
from monitor.diagnosis import diagnose_flow, diagnose_pipeline
from monitor.report import build_csv, build_pdf
from monitor.models import DEFAULT_THRESHOLDS, STAGES, HealthStatus

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

THRESHOLD_HELP = {
    "row_count_variation_pct": ("Row-count change limit (%)", "Warning above this % change vs. previous run; Critical above 2×."),
    "min_row_count": ("Minimum rows", "Critical if the output has fewer rows."),
    "missing_value_pct": ("Missing-value limit (%)", "Per column. Warning above; Critical above 2×."),
    "duplicate_pct": ("Duplicate limit (%)", "Duplicate rows tolerated before a Warning."),
    "duplicate_key_columns": ("Duplicate key columns", "Comma-separated. Blank = compare whole rows."),
    "freshness_max_age_hours": ("Max data age (hours)", "Warning when older; Critical above 2×."),
    "timestamp_column": ("Timestamp column", "Column holding record timestamps. Blank = use file modified time."),
    "slow_run_factor": ("Slow-run factor (×)", "A run this many times slower than usual is a Warning; twice that, Critical."),
}


def create_app(db_path: str | None = None) -> Flask:
    load_env()
    app = Flask(__name__)
    app.secret_key = os.environ.get("SECRET_KEY", "dev-secret-change-me")
    app.config["MAX_CONTENT_LENGTH"] = 50 * 1024 * 1024   # 50 MB per upload
    db = Database(db_path or os.environ.get("DPHM_DB", os.path.join(BASE_DIR, "monitor.db")))
    settings = Settings(db)
    notifier = EmailNotifier(db, settings, base_url=os.environ.get(
        "PUBLIC_URL", f"http://127.0.0.1:{os.environ.get('PORT', 5000)}"), explain=lambda pid: explain_text(pid))
    alerts = AlertService(db, notifier)
    manager = PipelineManager(db)
    health = HealthCheckService(db, alerts=alerts)
    flows = FlowMonitor(db, health)
    watcher = FolderWatcher(db, settings, manager, health, flows, alerts)
    app.extensions.update(db=db, manager=manager, health=health, flows=flows, settings=settings,
                          notifier=notifier, watcher=watcher)

    # ------------------------------------------------------------- diagnosis
    def diag_flow(name):
        f = flows.summary(name)
        return (f, diagnose_flow(f, db)) if f else (None, None)

    def diag_pipeline(p):
        if p.flow:
            return diag_flow(p.flow)[1]
        return diagnose_pipeline(p, db.latest_result(p.id), db)

    def explain_text(pid):
        p = db.get_pipeline(pid)
        d = diag_pipeline(p) if p else None
        if not d or not d["findings"]:
            return ""
        lines = []
        for x in d["findings"][:4]:
            lines += [f"- {x['title']} ({x['severity']}, {x['stage'] or 'pipeline'})", f"  What happened: {x['what']}",
                      f"  Likely cause: {x['cause']}"] + [f"  Evidence: {e}" for e in x["evidence"][:2]] + [f"  What to do: {x['fix']}"]
        return "\n".join(lines)

    app.extensions.update(diag_flow=diag_flow, diag_pipeline=diag_pipeline)

    # ------------------------------------------------------------------ helpers
    def pipeline_or_404(pid):
        try:
            return manager.get(pid)
        except LookupError:
            abort(404)

    def summaries():
        rows = []
        for p in manager.list():
            latest = db.latest_result(p.id)
            rows.append({"pipeline": p, "latest": latest,
                         "history": list(reversed(db.list_results(p.id, 24))),
                         "status": latest.status.value if latest else "Not checked",
                         "issues": latest.issues if latest else []})
        order = {"Critical": 0, "Warning": 1, "Not checked": 2, "Healthy": 3}
        rows.sort(key=lambda r: (order.get(r["status"], 9), r["pipeline"].name.lower()))
        return rows

    def form_thresholds(form):
        return {k: form.get(k, "") for k in DEFAULT_THRESHOLDS if k in form}

    @app.context_processor
    def inject():
        return {"unread_count": db.unread_count(), "CHECKS": CHECK_REGISTRY,
                "THRESHOLD_HELP": THRESHOLD_HELP, "FLOW_NAMES": flows.names(), "live": watcher.state()}

    @app.template_filter("ago")
    def ago(iso):
        from datetime import datetime, timezone
        try:
            t = datetime.fromisoformat(iso)
        except (TypeError, ValueError):
            return iso or ""
        secs = (datetime.now(timezone.utc) - t).total_seconds()
        if secs < 60:
            return "just now"
        for unit, size in (("day", 86400), ("hour", 3600), ("min", 60)):
            if secs >= size:
                n = int(secs // size)
                return f"{n} {unit}{'s' if n > 1 and unit != 'min' else ''} ago"
        return iso

    @app.template_filter("when")
    def when(iso):
        return (iso or "").replace("T", " ").replace("+00:00", " UTC")

    # ======================================================== HTML (dashboard)
    @app.get("/")
    def dashboard():  # UC4 View Pipeline Health
        items = [{"kind": "flow", **flows.summary(n)} for n in flows.names()]
        items += [{"kind": "single", **r, "last_checked": r["latest"].checked_at if r["latest"] else None}
                  for r in summaries() if not r["pipeline"].flow]
        order = {"Critical": 0, "Warning": 1, "Not checked": 2, "Healthy": 3}
        items.sort(key=lambda i: (order.get(i["status"], 9),
                                  (i["name"] if i["kind"] == "flow" else i["pipeline"].name).lower()))
        counts = {s: sum(1 for i in items if i["status"] == s) for s in ("Healthy", "Warning", "Critical", "Not checked")}
        last = max((i["last_checked"] for i in items if i["last_checked"]), default=None)
        for it in items:
            if it["kind"] == "flow":
                it["diag"] = diagnose_flow(it, db)
                stage_ids = [(st["stage"], st["pipeline"].id) for st in it["stages"]]
            else:
                it["diag"] = diagnose_pipeline(it["pipeline"], it["latest"], db)
                stage_ids = [("", it["pipeline"].id)]
            it["lanes"] = [(lbl, [r.status.value for r in reversed(db.list_results(pid, 30))]) for lbl, pid in stage_ids]
            it["display"] = it["name"] if it["kind"] == "flow" else it["pipeline"].name
            it["href"] = (url_for("flow_detail", name=it["name"]) if it["kind"] == "flow"
                          else url_for("pipeline_detail", pid=it["pipeline"].id))
            it["report"] = (url_for("report_pdf", flow=it["name"]) if it["kind"] == "flow"
                            else url_for("report_pdf", pid=it["pipeline"].id))
        ov = overview(db, items, 40)
        return render_template("dashboard.html", items=items, counts=counts, last=last, ov=ov)

    @app.get("/flows/<path:name>")
    def flow_detail(name):
        f, d = diag_flow(name)
        if not f:
            abort(404)
        n = min(int(request.args.get("n", 60) or 60), 500)
        charts = stage_series(db, [(st["stage"], st["pipeline"].id) for st in f["stages"]], name, n)
        return render_template("flow.html", f=f, d=d, STAGES=STAGES, charts=charts)

    @app.post("/flows/<path:name>/check")
    def run_flow(name):
        try:
            results = flows.run(name)
        except LookupError:
            abort(404)
        bad = sum(1 for r in results if r.status != HealthStatus.HEALTHY)
        flash(f"Checked {len(results)} stage(s) of {name}; {bad} need attention.", "success" if not bad else "warning")
        return redirect(request.form.get("next") or url_for("flow_detail", name=name))

    @app.route("/pipelines/new", methods=["GET", "POST"])
    def register_pipeline():  # UC1 Register Pipeline
        if request.method == "POST":
            f = request.form
            try:
                p = manager.register(f.get("name"), f.get("source_type"), f.get("source_path"),
                                     description=f.get("description", ""), table_name=f.get("table_name", ""),
                                     enabled_checks=f.getlist("checks"), thresholds=form_thresholds(f),
                                     flow=f.get("flow", ""), stage=f.get("stage", ""))
            except ValidationError as e:
                flash(str(e), "error")
                return render_template("register.html", form=f, enabled=f.getlist("checks"),
                                       th={**DEFAULT_THRESHOLDS, **form_thresholds(f)}), 400
            msg = f"Added {p.name}."
            if not p.expected_schema:
                msg += " Source could not be read yet — schema baseline will be captured on the first successful check."
            flash(msg, "success")
            return redirect(url_for("flow_detail", name=p.flow) if p.flow else url_for("dashboard"))
        pre = {k: request.args[k] for k in ("flow", "stage") if k in request.args}
        return render_template("register.html", form=pre, enabled=list(CHECK_REGISTRY),
                               th=DEFAULT_THRESHOLDS)

    @app.get("/pipelines/<int:pid>")
    def pipeline_detail(pid):  # UC5 View Detected Issues + UC6 View Monitoring History
        p = pipeline_or_404(pid)
        history = db.list_results(pid, 50)
        charts = stage_series(db, [(p.stage, p.id)], p.flow or None, 60)
        charts["runs"] = [r for r in charts["runs"] if r["stage"] == p.stage]
        d = diag_pipeline(p)
        if p.flow and d:      # a stage page only explains this stage's own problems
            mine = [x for x in d["findings"] if x["stage"] == p.stage]
            d = {**d, "findings": mine, "headline": mine[0]["title"] if mine else d["headline"]} if mine else None
        return render_template("pipeline.html", p=p, latest=history[0] if history else None, d=d,
                               charts=charts,
                               history=history, executions=db.list_executions(pid, 10))

    @app.get("/results/<int:rid>")
    def result_detail(rid):
        r = db.get_result(rid) or abort(404)
        return render_template("result.html", r=r, p=pipeline_or_404(r.pipeline_id))

    @app.route("/pipelines/<int:pid>/configure", methods=["GET", "POST"])
    def configure_pipeline(pid):  # UC2 Configure Monitoring
        p = pipeline_or_404(pid)
        if request.method == "POST":
            f = request.form
            try:
                manager.configure(pid, enabled_checks=f.getlist("checks"), thresholds=form_thresholds(f),
                                  description=f.get("description"), source_path=f.get("source_path"),
                                  table_name=f.get("table_name"), flow=f.get("flow"), stage=f.get("stage"))
            except ValidationError as e:
                flash(str(e), "error")
                return render_template("configure.html", p=p, enabled=f.getlist("checks"),
                                       th={**p.thresholds, **form_thresholds(f)}), 400
            flash("Monitoring settings saved.", "success")
            return redirect(url_for("pipeline_detail", pid=pid))
        return render_template("configure.html", p=p, enabled=p.enabled_checks, th=p.thresholds)

    @app.post("/pipelines/<int:pid>/reset-schema")
    def reset_schema(pid):
        pipeline_or_404(pid)
        try:
            manager.reset_schema_baseline(pid)
            flash("Expected schema updated from the current output.", "success")
        except Exception as e:
            flash(f"Could not read source: {e}", "error")
        return redirect(url_for("configure_pipeline", pid=pid))

    @app.post("/pipelines/<int:pid>/delete")
    def delete_pipeline(pid):
        p = pipeline_or_404(pid)
        manager.delete(pid)
        flash(f"Pipeline '{p.name}' deleted.", "success")
        return redirect(url_for("dashboard"))

    @app.post("/pipelines/<int:pid>/check")
    def run_check(pid):  # UC3 Run Pipeline Health Check
        pipeline_or_404(pid)
        r = health.run(pid)
        flash(f"Health check complete: {r.status.value} ({len(r.issues)} issue(s)).",
              "success" if r.status == HealthStatus.HEALTHY else "warning")
        return redirect(request.form.get("next") or url_for("pipeline_detail", pid=pid))

    @app.post("/check-all")
    def run_all():
        results = health.run_all()
        bad = sum(1 for r in results if r.status != HealthStatus.HEALTHY)
        flash(f"Checked {len(results)} pipeline(s); {bad} need attention.", "success" if not bad else "warning")
        return redirect(url_for("dashboard"))

    @app.post("/pipelines/<int:pid>/executions")
    def record_execution(pid):
        pipeline_or_404(pid)
        try:
            manager.record_execution(pid, request.form.get("status"), request.form.get("message", ""))
            flash("Execution recorded.", "success")
        except ValidationError as e:
            flash(str(e), "error")
        return redirect(url_for("pipeline_detail", pid=pid))

    @app.get("/notifications")
    def notifications():
        return render_template("notifications.html", items=db.list_notifications())

    @app.get("/notifications/<int:nid>")
    def open_notification(nid):  # UC7 Review Issue Notification
        n = db.get_notification(nid) or abort(404)
        db.mark_notification_read(nid)
        if n["result_id"]:
            return redirect(url_for("result_detail", rid=n["result_id"]))
        return redirect(url_for("pipeline_detail", pid=n["pipeline_id"]))

    @app.post("/notifications/<int:nid>/resend")
    def resend_notification(nid):
        n = db.get_notification(nid) or abort(404)
        notifier.background = False          # send now so the result shows on the page
        try:
            notifier.notify(nid)
        finally:
            notifier.background = True
        status = db.get_notification(nid)["email_status"]
        if status == "sent":
            flash(f"Email for {n['pipeline_name']} sent.", "success")
        else:
            flash(f"Email not sent: {status}.", "error")
        return redirect(url_for("notifications"))

    @app.post("/notifications/read-all")
    def read_all():
        db.mark_all_read()
        return redirect(url_for("notifications"))

    # ======================================================= automation settings
    @app.route("/settings", methods=["GET", "POST"])
    def settings_page():
        if request.method == "POST":
            f = request.form
            section = f.get("section")
            try:
                if section == "watch":
                    before = settings.get("interval_seconds")
                    settings.update({k: f.get(k) for k in ("watch_dir", "interval_seconds", "recheck_seconds",
                                                          "stale_minutes")})
                    if settings.get("interval_seconds") != before:
                        watcher.reschedule()
                    flash("Folder settings saved.", "success")
                elif section == "email":
                    settings.update({"email_enabled": "email_enabled" in f,
                                     "email_recipients": f.get("email_recipients", ""),
                                     "email_max_per_hour": f.get("email_max_per_hour")})
                    flash("Email settings saved.", "success")
            except SettingsError as e:
                flash(str(e), "error")
            return redirect(url_for("settings_page"))
        root = settings.watch_path()
        found = {sub: sorted(x for x in os.listdir(os.path.join(root, sub)) if x.lower().endswith(".csv"))
                 if os.path.isdir(os.path.join(root, sub)) else None for sub in ("raw", "transformed")}
        return render_template("settings.html", s=settings.all(), found=found, root=root,
                               email_status=notifier.status(), email_ready=notifier.configured())

    @app.post("/settings/test-email")
    def test_email():
        try:
            notifier.send_test()
            flash(f"Test email sent to {', '.join(settings.recipients())}. Check the inbox (and spam).", "success")
        except Exception as e:
            from monitor.notify import _short
            flash(f"Test email failed: {_short(e)}", "error")
        return redirect(url_for("settings_page"))

    # ============================================================ upload + mode
    @app.route("/upload", methods=["GET", "POST"])
    def upload():
        if request.method == "GET":
            return render_template("upload.html", form={})
        f = request.form
        files = {sub: request.files.get(sub) for sub in ("raw", "transformed")}
        files = {sub: fs for sub, fs in files.items() if fs and fs.filename}
        if not files:
            flash("Choose at least one CSV file: before or after transformation.", "error")
            return render_template("upload.html", form=f), 400
        default = os.path.splitext(next(iter(files.values())).filename)[0]
        name = secure_filename((f.get("name") or default).strip()).removesuffix(".csv")
        if not name:
            flash("Give the pipeline a name using letters, numbers, dashes or underscores.", "error")
            return render_template("upload.html", form=f), 400
        payload = {}
        for sub, fs in files.items():
            if not fs.filename.lower().endswith(".csv"):
                flash(f"{fs.filename} is not a .csv file.", "error")
                return render_template("upload.html", form=f), 400
            data = fs.read()
            try:
                header = data.decode("utf-8-sig").splitlines()[0]
            except (UnicodeDecodeError, IndexError):
                flash(f"{fs.filename} is empty or not a UTF-8 text CSV.", "error")
                return render_template("upload.html", form=f), 400
            if not header.strip():
                flash(f"{fs.filename} has no header row.", "error")
                return render_template("upload.html", form=f), 400
            payload[sub] = data
        root = settings.watch_path()
        for sub, data in payload.items():
            folder = os.path.join(root, sub)
            os.makedirs(folder, exist_ok=True)
            tmp = os.path.join(folder, f".upload-{name}.tmp")
            with open(tmp, "wb") as out:
                out.write(data)
            os.replace(tmp, os.path.join(folder, f"{name}.csv"))
        results = watcher.check_flow(name)
        bad = sum(1 for r in results if r.status != HealthStatus.HEALTHY)
        which = ("both files" if len(payload) == 2 else
                 {"raw": "the before-transformation file", "transformed": "the after-transformation file"}[next(iter(payload))])
        flash(f"Uploaded {which} for {name} and checked {'them' if len(payload) == 2 else 'it'}: "
              + (f"{bad} stage(s) need attention." if bad else "no problems found."),
              "warning" if bad else "success")
        return redirect(url_for("flow_detail", name=name))

    @app.errorhandler(413)
    def too_large(e):
        flash("That file is larger than 50 MB.", "error")
        return redirect(url_for("upload"))

    @app.post("/mode")
    def set_mode():
        mode = request.form.get("mode")
        try:
            watcher.set_mode(mode)
        except ValueError:
            abort(400)
        flash("Automatic mode: the folder is scanned every "
              f"{settings.get('interval_seconds')} seconds." if mode == "automatic"
              else "Manual upload mode: automatic scanning is off. Upload CSVs to check them.", "success")
        return redirect(request.form.get("next") or url_for("dashboard"))

    @app.post("/scan-now")
    def scan_now():
        r = watcher.scan(force=True)
        flash(f"Scan complete. {r['summary']}" if not r["error"] else f"Scan failed: {r['error']}",
              "success" if not r["error"] else "error")
        return redirect(request.form.get("next") or url_for("dashboard"))

    @app.post("/scheduler/<action>")
    def scheduler_action(action):
        if action == "pause":
            watcher.pause()
            flash("Automatic scanning paused.", "warning")
        elif action == "resume":
            watcher.resume()
            flash("Automatic scanning resumed.", "success")
        else:
            abort(404)
        return redirect(request.form.get("next") or url_for("settings_page"))

    @app.get("/api/live")
    def api_live():
        """Polled by every page: tells the browser when to redraw."""
        return jsonify({"marker": db.change_marker(), "unread": db.unread_count(), **watcher.state()})

    # ============================================================ JSON BackendAPI
    def cfg_json(p):
        return {"id": p.id, "name": p.name, "description": p.description, "source_type": p.source_type,
                "source_path": p.source_path, "table_name": p.table_name, "flow": p.flow, "stage": p.stage,
                "enabled_checks": p.enabled_checks,
                "thresholds": p.thresholds, "expected_schema": p.expected_schema, "created_at": p.created_at}

    @app.errorhandler(ValidationError)
    def bad_request(e):
        return jsonify(error=str(e)), 400

    @app.get("/api/checks")
    def api_checks():
        return jsonify([{"name": n, "label": c.label} for n, c in CHECK_REGISTRY.items()])

    @app.get("/api/pipelines")
    def api_list():
        return jsonify([{**cfg_json(r["pipeline"]), "status": r["status"],
                         "last_checked": r["latest"].checked_at if r["latest"] else None,
                         "issue_count": len(r["issues"])} for r in summaries()])

    @app.post("/api/pipelines")
    def api_register():
        d = request.get_json(force=True, silent=True) or {}
        p = manager.register(d.get("name"), d.get("source_type", "csv"), d.get("source_path"),
                             description=d.get("description", ""), table_name=d.get("table_name", ""),
                             enabled_checks=d.get("enabled_checks"), thresholds=d.get("thresholds"),
                             flow=d.get("flow", ""), stage=d.get("stage", ""))
        return jsonify(cfg_json(p)), 201

    @app.get("/api/pipelines/<int:pid>")
    def api_get(pid):
        p = pipeline_or_404(pid)
        latest = db.latest_result(pid)
        return jsonify({**cfg_json(p), "latest_result": latest.to_dict() if latest else None})

    @app.put("/api/pipelines/<int:pid>/config")
    def api_configure(pid):
        pipeline_or_404(pid)
        d = request.get_json(force=True, silent=True) or {}
        p = manager.configure(pid, enabled_checks=d.get("enabled_checks"), thresholds=d.get("thresholds"),
                              description=d.get("description"), source_path=d.get("source_path"),
                              table_name=d.get("table_name"), flow=d.get("flow"), stage=d.get("stage"))
        return jsonify(cfg_json(p))

    @app.delete("/api/pipelines/<int:pid>")
    def api_delete(pid):
        pipeline_or_404(pid)
        manager.delete(pid)
        return "", 204

    @app.post("/api/pipelines/<int:pid>/check")
    def api_check(pid):
        pipeline_or_404(pid)
        return jsonify(health.run(pid).to_dict())

    @app.get("/api/pipelines/<int:pid>/history")
    def api_history(pid):
        pipeline_or_404(pid)
        limit = min(int(request.args.get("limit", 50)), 500)
        return jsonify([r.to_dict() for r in db.list_results(pid, limit)])

    @app.post("/api/pipelines/<int:pid>/executions")
    def api_execution(pid):
        """Pipelines call this at the end of a run to report success/failure (FR2)."""
        pipeline_or_404(pid)
        d = request.get_json(force=True, silent=True) or {}
        eid = manager.record_execution(pid, d.get("status"), d.get("message", ""))
        result = health.run(pid).to_dict() if d.get("run_check") else None
        return jsonify({"execution_id": eid, "health_result": result}), 201

    def flow_json(f):
        return {"name": f["name"], "status": f["status"], "last_checked": f["last_checked"],
                "diagnosis": diagnose_flow(f, db),
                "first_problem_stage": f["first_problem"]["stage"] if f["first_problem"] else None,
                "missing_stages": f["missing"],
                "stages": [{"stage": st["stage"], "pipeline_id": st["pipeline"].id, "status": st["status"],
                            "row_count": st["latest"].row_count if st["latest"] else None,
                            "issues": [o.to_dict() for o in st["issues"]]} for st in f["stages"]],
                "handoffs": [{**h, "status": h["status"].value} for h in f["handoffs"] if h]}

    @app.get("/api/flows")
    def api_flows():
        return jsonify([flow_json(flows.summary(n)) for n in flows.names()])

    @app.get("/api/flows/<path:name>")
    def api_flow(name):
        f = flows.summary(name) or abort(404)
        return jsonify(flow_json(f))

    @app.post("/api/flows/<path:name>/check")
    def api_flow_check(name):
        try:
            flows.run(name)
        except LookupError:
            abort(404)
        return jsonify(flow_json(flows.summary(name)))

    # ================================================================ reports
    def report_units():
        """Everything, or one pipeline (?flow=name) or one hand-added pipeline (?pid=id)."""
        flow, pid = request.args.get("flow"), request.args.get("pid", type=int)
        units = []
        names = [flow] if flow else ([] if pid else flows.names())
        for n in names:
            f, d = diag_flow(n)
            if not f:
                abort(404)
            units.append({"name": n, "status": f["status"], "diagnosis": d,
                          "stages": [(st["stage"], st["pipeline"]) for st in f["stages"]]})
        singles = [db.get_pipeline(pid)] if pid else ([] if flow else [p for p in manager.list() if not p.flow])
        for p in singles:
            if not p:
                abort(404)
            latest = db.latest_result(p.id)
            units.append({"name": p.name, "status": latest.status.value if latest else "Not checked",
                          "diagnosis": diag_pipeline(p), "stages": [("", p)]})
        return units, (flow or (db.get_pipeline(pid).name if pid else "all-pipelines"))

    def _fname(base, ext):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M")
        return f"pipeline-health-{secure_filename(base) or 'report'}-{stamp}.{ext}"

    @app.get("/report.pdf")
    def report_pdf():
        units, base = report_units()
        pdf = build_pdf(units, db, mode="Automatic" if watcher.mode == "automatic" else "Manual upload")
        return Response(pdf, mimetype="application/pdf",
                        headers={"Content-Disposition": f'attachment; filename="{_fname(base, "pdf")}"'})

    @app.get("/report.csv")
    def report_csv():
        units, base = report_units()
        return Response(build_csv(units, db), mimetype="text/csv",
                        headers={"Content-Disposition": f'attachment; filename="{_fname(base, "csv")}"'})

    @app.get("/api/flows/<path:name>/charts")
    def api_flow_charts(name):
        f = flows.summary(name) or abort(404)
        n = min(int(request.args.get("n", 60) or 60), 500)
        return jsonify(stage_series(db, [(st["stage"], st["pipeline"].id) for st in f["stages"]], name, n))

    @app.post("/api/flows/<path:name>/runs")
    def api_stage_run(name):
        """An ETL job reports one stage run: {stage, status, duration_ms?, message?}."""
        d = request.get_json(force=True, silent=True) or {}
        stage, status = str(d.get("stage", "")).lower(), str(d.get("status", "success")).lower()
        if stage not in STAGES or status not in ("success", "failed", "running"):
            return jsonify(error="stage must be extract/transform/load and status success/failed/running"), 400
        dur = d.get("duration_ms")
        rid = db.insert_stage_run(name, stage, status, int(dur) if dur is not None else None, d.get("message", ""))
        return jsonify({"run_id": rid}), 201

    @app.get("/api/notifications")
    def api_notifications():
        return jsonify(db.list_notifications(unread_only=request.args.get("unread") == "1"))

    @app.post("/api/notifications/<int:nid>/read")
    def api_read(nid):
        db.get_notification(nid) or abort(404)
        db.mark_notification_read(nid)
        return "", 204

    return app


if __name__ == "__main__":
    debug = os.environ.get("FLASK_DEBUG") == "1"
    application = create_app()
    # With the debug reloader Flask runs this file twice; start the scheduler only in the serving process.
    if not debug or os.environ.get("WERKZEUG_RUN_MAIN") == "true":
        application.extensions["watcher"].start()
        st = application.extensions["watcher"].state()
        print(f" * Watching {st['watch_dir']}/raw and {st['watch_dir']}/transformed every {st['interval_seconds']} s"
              + (" (paused)" if not st["running"] else ""))
    application.run(debug=debug, port=int(os.environ.get("PORT", 5000)), threaded=True)
