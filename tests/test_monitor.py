"""Unit + integration tests, grouped by requirement (see P1 §II.A).
Run:  python -m pytest -q
"""
import csv
import os
import sqlite3
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from monitor import Database, HealthCheckService, PipelineManager, ValidationError  # noqa: E402
from monitor.checks import CHECK_REGISTRY, CheckContext, HealthCheck, register  # noqa: E402
from monitor.checks.builtin import (DuplicateCheck, FreshnessCheck, NullValueCheck,  # noqa: E402
                                    RowCountCheck, SchemaCheck)
from monitor.models import (CheckOutcome, HealthStatus as S, PipelineConfiguration,  # noqa: E402
                            PipelineOutput)


def write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def cfg(**th):
    return PipelineConfiguration(id=1, name="t", description="", source_type="csv", source_path="x",
                                 thresholds={**PipelineConfiguration(None, "", "", "", "").thresholds, **th})


def out(cols, rows):
    return PipelineOutput(columns=cols, rows=[dict(zip(cols, r)) for r in rows])


@pytest.fixture
def env(tmp_path):
    db = Database(str(tmp_path / "m.db"))
    path = tmp_path / "data.csv"
    write_csv(path, ["id", "name", "amount"], [[i, f"n{i}", i * 1.5] for i in range(100)])
    return db, PipelineManager(db), HealthCheckService(db), path


# FR1 Pipeline Registration ----------------------------------------------------
def test_register_captures_schema_and_lists(env):
    db, mgr, _, path = env
    p = mgr.register("Orders", "csv", str(path))
    assert p.id and p.expected_schema == {"id": "integer", "name": "string", "amount": "float"}
    assert [x.name for x in mgr.list()] == ["Orders"]


def test_register_validation(env):
    _, mgr, _, path = env
    mgr.register("A", "csv", str(path))
    with pytest.raises(ValidationError):
        mgr.register("A", "csv", str(path))          # duplicate name
    with pytest.raises(ValidationError):
        mgr.register("", "csv", str(path))
    with pytest.raises(ValidationError):
        mgr.register("B", "sqlite", "x.db")            # table missing
    with pytest.raises(ValidationError):
        mgr.register("C", "csv", str(path), enabled_checks=["nope"])


# FR2 Execution Monitoring -----------------------------------------------------
def test_execution_failed_is_critical(env):
    db, mgr, svc, path = env
    p = mgr.register("P", "csv", str(path))
    assert next(o for o in svc.run(p.id).outcomes if o.check == "execution").status == S.SKIPPED
    mgr.record_execution(p.id, "failed", "boom")
    r = svc.run(p.id)
    assert r.status == S.CRITICAL and "boom" in r.issues[0].message


# FR3 Row Count Monitoring -----------------------------------------------------
@pytest.mark.parametrize("prev,now,expected", [(None, 100, S.HEALTHY), (100, 110, S.HEALTHY),
                                               (100, 75, S.WARNING), (100, 40, S.CRITICAL)])
def test_row_count(prev, now, expected):
    o = RowCountCheck().execute(out(["a"], [[i] for i in range(now)]), cfg(row_count_variation_pct=20),
                                CheckContext(previous_row_count=prev))
    assert o.status == expected


def test_row_count_below_minimum_is_critical():
    o = RowCountCheck().execute(out(["a"], []), cfg(min_row_count=1), CheckContext())
    assert o.status == S.CRITICAL


# FR4 Missing Value Detection --------------------------------------------------
def test_missing_values():
    rows = [[i, None if i < 8 else "x"] for i in range(100)]   # 8% nulls in b
    assert NullValueCheck().execute(out(["a", "b"], rows), cfg(missing_value_pct=10), CheckContext()).status == S.HEALTHY
    assert NullValueCheck().execute(out(["a", "b"], rows), cfg(missing_value_pct=5), CheckContext()).status == S.WARNING
    assert NullValueCheck().execute(out(["a", "b"], rows), cfg(missing_value_pct=2), CheckContext()).status == S.CRITICAL


def test_csv_null_tokens_are_detected(env):
    db, mgr, svc, path = env
    write_csv(path, ["id", "v"], [[1, "NULL"], [2, "n/a"], [3, ""], [4, "ok"]])
    p = mgr.register("N", "csv", str(path), enabled_checks=["missing_values"])
    o = svc.run(p.id).outcomes[0]
    assert o.details["per_column_pct"]["v"] == 75.0


# FR5 Duplicate Detection ------------------------------------------------------
def test_duplicates_full_row_and_key():
    rows = [[1, "a"], [1, "a"], [2, "b"], [2, "c"]]
    full = DuplicateCheck().execute(out(["id", "v"], rows), cfg(), CheckContext())
    keyed = DuplicateCheck().execute(out(["id", "v"], rows), cfg(duplicate_key_columns=["id"]), CheckContext())
    assert full.details["duplicate_rows"] == 1 and keyed.details["duplicate_rows"] == 2
    assert full.status != S.HEALTHY


# FR6 Schema Monitoring --------------------------------------------------------
def test_schema_changes():
    c = cfg()
    c.expected_schema = {"id": "integer", "amount": "float"}
    assert SchemaCheck().execute(out(["id", "amount"], [[1, 2.5]]), c, CheckContext()).status == S.HEALTHY
    assert SchemaCheck().execute(out(["id", "amount", "x"], [[1, 2.5, "y"]]), c, CheckContext()).status == S.WARNING
    assert SchemaCheck().execute(out(["id"], [[1]]), c, CheckContext()).status == S.CRITICAL
    assert SchemaCheck().execute(out(["id", "amount"], [[1, "abc"]]), c, CheckContext()).status == S.CRITICAL


# FR7 Data Freshness Monitoring ------------------------------------------------
def test_freshness_by_column():
    from datetime import datetime, timedelta, timezone
    now = datetime.now(timezone.utc)
    stamp = lambda h: (now - timedelta(hours=h)).isoformat()  # noqa: E731
    c = cfg(timestamp_column="ts", freshness_max_age_hours=10)
    assert FreshnessCheck().execute(out(["ts"], [[stamp(1)], [stamp(30)]]), c, CheckContext()).status == S.HEALTHY
    assert FreshnessCheck().execute(out(["ts"], [[stamp(15)]]), c, CheckContext()).status == S.WARNING
    assert FreshnessCheck().execute(out(["ts"], [[stamp(25)]]), c, CheckContext()).status == S.CRITICAL


# FR8 Pipeline Health Status ---------------------------------------------------
def test_overall_status_is_worst():
    assert S.worst([S.HEALTHY, S.WARNING, S.SKIPPED]) == S.WARNING
    assert S.worst([S.WARNING, S.CRITICAL]) == S.CRITICAL
    assert S.worst([S.SKIPPED]) == S.HEALTHY


def test_unavailable_source_reports_critical(env):
    db, mgr, svc, path = env
    p = mgr.register("Gone", "csv", str(path))
    os.remove(path)
    r = svc.run(p.id)
    assert r.status == S.CRITICAL and r.outcomes[0].check == "data_source"


# FR10 Monitoring History + NFR2 Reliability ----------------------------------
def test_history_persists_across_restart(env, tmp_path):
    db, mgr, svc, path = env
    p = mgr.register("H", "csv", str(path))
    for _ in range(3):
        svc.run(p.id)
    db2 = Database(str(tmp_path / "m.db"))     # simulate restart
    assert len(db2.list_results(p.id)) == 3 and db2.get_pipeline(p.id).name == "H"


# FR11 Threshold Configuration -------------------------------------------------
def test_configure_thresholds_and_checks(env):
    _, mgr, svc, path = env
    p = mgr.register("C", "csv", str(path))
    p = mgr.configure(p.id, enabled_checks=["row_count", "schema"], thresholds={"missing_value_pct": "12.5",
                                                                                 "duplicate_key_columns": "id, name"})
    assert p.enabled_checks == ["row_count", "schema"]
    assert p.thresholds["missing_value_pct"] == 12.5 and p.thresholds["duplicate_key_columns"] == ["id", "name"]
    assert {o.check for o in svc.run(p.id).outcomes} == {"row_count", "schema"}
    with pytest.raises(ValidationError):
        mgr.configure(p.id, thresholds={"missing_value_pct": "-1"})


# FR12 Issue Notification ------------------------------------------------------
def test_notification_on_problem_not_repeated(env):
    db, mgr, svc, path = env
    p = mgr.register("Alert", "csv", str(path))
    svc.run(p.id)
    assert db.unread_count() == 0
    mgr.record_execution(p.id, "failed")
    svc.run(p.id)
    svc.run(p.id)                                   # same problem again => no new alert
    assert db.unread_count() == 1
    write_csv(path, ["id"], [[1]])                  # new problems => new alert
    svc.run(p.id)
    assert db.unread_count() == 2


# NFR4 Maintainability: a new check plugs in without touching existing ones --
def test_new_check_can_be_added(env):
    @register
    class AlwaysWarn(HealthCheck):
        name, label = "always_warn_test", "Always warn"

        def execute(self, output, config, ctx):
            return CheckOutcome(self.name, S.WARNING, "demo")
    try:
        _, mgr, svc, path = env
        p = mgr.register("X", "csv", str(path), enabled_checks=["always_warn_test"])
        assert svc.run(p.id).status == S.WARNING
    finally:
        CHECK_REGISTRY.pop("always_warn_test")


# SQLite table source (Constraint 2) ------------------------------------------
def test_sqlite_source(tmp_path):
    src = tmp_path / "wh.db"
    con = sqlite3.connect(src)
    con.execute("CREATE TABLE t (id INTEGER, v TEXT)")
    con.executemany("INSERT INTO t VALUES (?,?)", [(1, "a"), (2, None)])
    con.commit()
    con.close()
    db = Database(str(tmp_path / "m.db"))
    p = PipelineManager(db).register("S", "sqlite", str(src), table_name="t", enabled_checks=["missing_values"])
    r = HealthCheckService(db).run(p.id)
    assert r.row_count == 2 and r.status == S.CRITICAL


# Web + API (UC1-UC7) and NFR1 Performance -----------------------------------
def test_web_and_api_flow(tmp_path):
    data = tmp_path / "d.csv"
    write_csv(data, ["id", "v"], [[i, "x"] for i in range(50)])
    app = create_app(str(tmp_path / "web.db"))
    c = app.test_client()
    r = c.post("/api/pipelines", json={"name": "API", "source_path": str(data)})
    assert r.status_code == 201
    pid = r.get_json()["id"]
    assert c.put(f"/api/pipelines/{pid}/config", json={"thresholds": {"missing_value_pct": 1}}).status_code == 200
    assert c.post(f"/api/pipelines/{pid}/executions", json={"status": "failed", "run_check": True}).status_code == 201
    assert c.get(f"/api/pipelines/{pid}").get_json()["latest_result"]["status"] == "Critical"
    assert len(c.get(f"/api/pipelines/{pid}/history").get_json()) == 1
    notes = c.get("/api/notifications").get_json()
    assert len(notes) == 1
    assert c.post("/api/pipelines", json={"name": ""}).status_code == 400
    # HTML pages
    for url in ["/", "/pipelines/new", f"/pipelines/{pid}", f"/pipelines/{pid}/configure", "/notifications",
                f"/results/{notes[0]['result_id']}"]:
        t = time.perf_counter()
        assert c.get(url).status_code == 200, url
        assert time.perf_counter() - t < 3          # NFR1
    assert c.get(f"/notifications/{notes[0]['id']}").status_code == 302   # UC7 opens + marks read
    assert c.get("/api/notifications?unread=1").get_json() == []
    r = c.post("/pipelines/new", data={"name": "Form", "source_type": "csv", "source_path": str(data),
                                       "checks": ["row_count"], "missing_value_pct": "5"})
    assert r.status_code == 302
    assert c.post(f"/pipelines/{pid}/check").status_code == 302
    assert c.get("/pipelines/999").status_code == 404


# ETL stages (Extract -> Transform -> Load) -----------------------------------
from monitor import FlowMonitor  # noqa: E402


def make_flow(tmp_path, n_extract, n_transform, n_load, transform_nulls=0):
    db = Database(str(tmp_path / "flow.db"))
    mgr, svc = PipelineManager(db), HealthCheckService(db)
    paths = {}
    for stage, n in (("extract", n_extract), ("transform", n_transform), ("load", n_load)):
        paths[stage] = tmp_path / f"{stage}.csv"
        nulls = transform_nulls if stage == "transform" else 0
        write_csv(paths[stage], ["id", "v"], [[i, "" if i < nulls else "x"] for i in range(n)])
        mgr.register("", "csv", str(paths[stage]), flow="Orders", stage=stage,
                     enabled_checks=["missing_values", "duplicates", "schema"])
    return db, mgr, FlowMonitor(db, svc)


def test_stage_registration_rules(env):
    _, mgr, _, path = env
    p = mgr.register("", "csv", str(path), flow="Orders", stage="extract")
    assert p.name == "Orders – Extract" and p.stage == "extract"
    with pytest.raises(ValidationError):
        mgr.register("", "csv", str(path), flow="Orders", stage="extract")     # stage already exists
    with pytest.raises(ValidationError):
        mgr.register("X", "csv", str(path), flow="Orders", stage="publish")    # unknown stage
    with pytest.raises(ValidationError):
        mgr.register("Y", "csv", str(path), flow="", stage="load")             # stage without pipeline


def test_flow_healthy_when_rows_flow_through(tmp_path):
    _, _, flows = make_flow(tmp_path, 100, 90, 90)        # transform filters 10%, load writes all
    flows.run("Orders")
    f = flows.summary("Orders")
    assert f["status"] == "Healthy" and f["first_problem"] is None
    assert [h["status"] for h in f["handoffs"]] == [S.HEALTHY, S.HEALTHY]


def test_flow_finds_first_failing_stage(tmp_path):
    _, _, flows = make_flow(tmp_path, 100, 100, 100, transform_nulls=30)
    flows.run("Orders")
    f = flows.summary("Orders")
    assert f["status"] == "Critical" and f["first_problem"]["stage"] == "transform"
    assert [st["status"] for st in f["stages"]] == ["Healthy", "Critical", "Healthy"]


def test_flow_handoff_detects_lost_and_extra_rows(tmp_path):
    _, _, flows = make_flow(tmp_path, 100, 120, 60)
    flows.run("Orders")
    f = flows.summary("Orders")
    et, tl = f["handoffs"]
    assert et["status"] == S.WARNING and "more rows" in et["message"]          # transform added rows
    assert tl["status"] == S.CRITICAL and tl["to_rows"] == 60                  # load lost 50%
    assert f["first_problem"]["stage"] == "transform"


def test_old_database_is_upgraded(tmp_path):
    path = tmp_path / "old.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE pipelines (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE,"
                " description TEXT DEFAULT '', source_type TEXT NOT NULL, source_path TEXT NOT NULL,"
                " table_name TEXT DEFAULT '', enabled_checks TEXT NOT NULL, thresholds TEXT NOT NULL,"
                " expected_schema TEXT, created_at TEXT NOT NULL)")
    con.execute("INSERT INTO pipelines (name, source_type, source_path, enabled_checks, thresholds, created_at)"
                " VALUES ('Old', 'csv', 'x.csv', '[]', '{}', '2026-01-01')")
    con.commit()
    con.close()
    db = Database(str(path))
    old = db.get_pipeline_by_name("Old")
    assert old.flow == "" and old.stage == ""


def test_flow_pages_and_api(tmp_path):
    for stage in ("extract", "transform", "load"):
        write_csv(tmp_path / f"{stage}.csv", ["id"], [[i] for i in range(10)])
    app = create_app(str(tmp_path / "web.db"))
    c = app.test_client()
    for stage in ("extract", "transform"):
        assert c.post("/api/pipelines", json={"source_path": str(tmp_path / f"{stage}.csv"),
                                              "flow": "Sales", "stage": stage}).status_code == 201
    r = c.post("/pipelines/new", data={"name": "", "source_type": "csv", "source_path": str(tmp_path / "load.csv"),
                                       "flow": "Sales", "stage": "load", "checks": ["row_count"]})
    assert r.status_code == 302 and "/flows/Sales" in r.headers["Location"]
    f = c.post("/api/flows/Sales/check").get_json()
    assert f["status"] == "Healthy" and [s["stage"] for s in f["stages"]] == ["extract", "transform", "load"]
    assert c.get("/flows/Sales").status_code == 200
    assert c.get("/").status_code == 200
    assert c.get("/pipelines/new?flow=Sales&stage=load").status_code == 200
    assert c.get("/flows/Nope").status_code == 404


# Automation: folder watcher, scheduler, email alerts, live updates ------------
from monitor import AlertService, EmailNotifier, FolderWatcher, Settings, SettingsError  # noqa: E402


class FakeMailtrap:
    """Stands in for Mailtrap's HTTPS API."""
    def __init__(self, status=200, body='{"success": true, "message_ids": ["x"]}'):
        self.calls, self.status, self.body = [], status, body

    def __call__(self, url, payload, headers):
        self.calls.append((url, payload, headers))
        return self.status, self.body


def make_watcher(tmp_path, notifier_factory=None):
    db = Database(str(tmp_path / "auto.db"))
    st = Settings(db)
    st.update({"watch_dir": str(tmp_path / "etl")})
    notifier = notifier_factory(db, st) if notifier_factory else None
    alerts = AlertService(db, notifier)
    mgr, health = PipelineManager(db), HealthCheckService(db, alerts=alerts)
    flows = FlowMonitor(db, health)
    return db, st, FolderWatcher(db, st, mgr, health, flows, alerts), flows


def write_pair(tmp_path, name, raw_rows, transformed_rows, cols=("id", "v")):
    for sub, rows in (("raw", raw_rows), ("transformed", transformed_rows)):
        (tmp_path / "etl" / sub).mkdir(parents=True, exist_ok=True)
        write_csv(tmp_path / "etl" / sub / f"{name}.csv", list(cols), rows)


def test_watcher_registers_pairs_and_checks_only_changes(tmp_path):
    db, _, w, flows = make_watcher(tmp_path)
    write_pair(tmp_path, "orders", [[i, "x"] for i in range(100)], [[i, "x"] for i in range(90)])
    assert w.scan()["checked"] == 2
    f = flows.summary("orders")
    assert [s["stage"] for s in f["stages"]] == ["extract", "transform"] and f["status"] == "Healthy"
    assert w.scan()["checked"] == 0                       # nothing changed -> nothing re-checked
    time.sleep(0.01)
    write_pair(tmp_path, "orders", [[i, "x"] for i in range(100)], [[i, ""] for i in range(90)])
    assert w.scan()["checked"] == 2
    assert flows.summary("orders")["first_problem"]["stage"] == "transform"


def test_watcher_alerts_on_bad_handoff(tmp_path):
    db, _, w, _ = make_watcher(tmp_path)
    write_pair(tmp_path, "sales", [[i, "x"] for i in range(50)], [[i, "x"] for i in range(50)])
    w.scan()
    write_pair(tmp_path, "sales", [[i, "x"] for i in range(50)], [[i % 50, "x"] for i in range(60)])
    w.scan()
    msgs = [n["message"] for n in db.list_notifications()]
    assert any("more rows than Extract" in m for m in msgs)


def test_row_count_uses_median_so_recovery_is_not_flagged(tmp_path):
    db, _, w, _ = make_watcher(tmp_path)
    for n in (100, 102, 98, 40, 101):                     # one bad batch, then back to normal
        write_pair(tmp_path, "t", [[i, "x"] for i in range(n)], [[i, "x"] for i in range(n)])
        time.sleep(0.01)
        w.scan()
    statuses = [r.status for r in db.list_results(1, 10)]
    assert statuses[0] == S.HEALTHY and S.CRITICAL in statuses   # the 40 was caught, the 101 was not


def test_watcher_survives_bad_folder(tmp_path):
    _, st, w, _ = make_watcher(tmp_path)
    r = w.scan()
    assert r["error"] is None and "0 files" in r["summary"]


def test_scheduler_start_pause_resume(tmp_path):
    _, st, w, _ = make_watcher(tmp_path)
    st.update({"interval_seconds": 60})
    w.start()
    try:
        assert w.running and w.next_run()
        w.pause()
        assert not w.running and st.get("scheduler_paused") is True
        w.resume()
        assert w.running
        st.update({"interval_seconds": 30})
        w.reschedule()
        assert w.scheduler.get_job("scan").trigger.interval.total_seconds() == 30
    finally:
        w.stop()


def test_settings_validation(tmp_path):
    st = Settings(Database(str(tmp_path / "s.db")))
    with pytest.raises(SettingsError):
        st.update({"interval_seconds": 2})
    with pytest.raises(SettingsError):
        st.update({"email_recipients": "a@b.com, not-an-email"})
    st.update({"email_recipients": "a@b.com; c@d.org", "email_enabled": "on"})
    assert st.recipients() == ["a@b.com", "c@d.org"] and st.get("email_enabled") is True


def mailtrap_env(monkeypatch, sender=None):
    monkeypatch.setenv("MAILTRAP_API_TOKEN", "mt-test-token")
    if sender:
        monkeypatch.setenv("EMAIL_FROM", sender)
    else:
        monkeypatch.delenv("EMAIL_FROM", raising=False)


def test_mailtrap_email_sent_with_diagnosis_and_rate_limited(tmp_path, monkeypatch):
    from monitor.notify import MailtrapProvider, MAILTRAP_URL
    mailtrap_env(monkeypatch)
    http = FakeMailtrap()
    db, st, w, _ = make_watcher(tmp_path, lambda db, st: EmailNotifier(
        db, st, provider=MailtrapProvider(http), background=False, explain=lambda pid: "Transform emptied 'v'."))
    st.update({"email_enabled": True, "email_recipients": "me@example.com", "email_max_per_hour": 1})
    write_pair(tmp_path, "o", [[i, "x"] for i in range(10)], [[i, ""] for i in range(10)])
    w.scan()
    assert len(http.calls) == 1
    url, payload, headers = http.calls[0]
    assert url == MAILTRAP_URL and headers["Authorization"] == "Bearer mt-test-token"
    assert payload["from"]["email"] == "hello@demomailtrap.co" and payload["to"] == [{"email": "me@example.com"}]
    assert "[Critical]" in payload["subject"] and "Transform emptied 'v'." in payload["text"]
    assert [n["email_status"] for n in db.list_notifications()] == ["sent"]
    nid = w.alerts.raise_alert(db.list_pipelines()[0].id, None, "Warning", "second problem")
    assert db.get_notification(nid)["email_status"] == "skipped: hourly limit"


def test_mailtrap_custom_sender(tmp_path, monkeypatch):
    from monitor.notify import MailtrapProvider
    mailtrap_env(monkeypatch, "alerts@ourteam.dev")
    http = FakeMailtrap()
    db, st, _, _ = make_watcher(tmp_path, None)
    st.update({"email_recipients": "a@b.com"})
    EmailNotifier(db, st, provider=MailtrapProvider(http), background=False).send_test()
    assert http.calls[0][1]["from"]["email"] == "alerts@ourteam.dev"


def test_mailtrap_errors_are_reported(tmp_path, monkeypatch):
    from monitor.notify import MailtrapProvider
    mailtrap_env(monkeypatch)
    db, st, _, _ = make_watcher(tmp_path, None)
    st.update({"email_enabled": True, "email_recipients": "a@b.com"})
    pid = PipelineManager(db).register("p", "csv", "x.csv").id
    for status, body, expect in [
        (401, '{"errors":["Unauthorized"]}', "failed: Mailtrap rejected the API token (HTTP 401)"),
        (403, '{"success":false,"errors":["Demo domains can only be used to send emails to account owners"]}',
         "the demo sender can only email your own Mailtrap account address"),
    ]:
        n = EmailNotifier(db, st, provider=MailtrapProvider(FakeMailtrap(status, body)), background=False)
        nid = db.insert_notification(pid, None, "Critical", "x")
        n.notify(nid)
        assert expect in db.get_notification(nid)["email_status"]


def test_email_off_or_not_configured(tmp_path, monkeypatch):
    monkeypatch.delenv("MAILTRAP_API_TOKEN", raising=False)
    db, st, w, _ = make_watcher(tmp_path, lambda db, st: EmailNotifier(db, st, background=False))
    write_pair(tmp_path, "o", [[i, "x"] for i in range(10)], [[i, ""] for i in range(10)])
    w.scan()
    assert {n["email_status"] for n in db.list_notifications()} == {"off"}
    st.update({"email_enabled": True, "email_recipients": "a@b.com"})
    nid = db.insert_notification(1, None, "Critical", "x")
    w.alerts.notifier.notify(nid)
    assert db.get_notification(nid)["email_status"] == "not set up"
    assert "MAILTRAP_API_TOKEN" in w.alerts.notifier.status()


def test_live_api_and_automation_pages(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    app = create_app(str(tmp_path / "web.db"))
    c = app.test_client()
    st = app.extensions["settings"]
    st.update({"watch_dir": str(tmp_path / "etl")})
    m1 = c.get("/api/live").get_json()["marker"]
    write_pair(tmp_path, "orders", [[i, "x"] for i in range(20)], [[i, "x"] for i in range(20)])
    assert c.post("/scan-now").status_code == 302
    d = c.get("/api/live").get_json()
    assert d["marker"] != m1 and "Watching 2 files" in d["summary"]
    assert c.get("/settings").status_code == 200 and c.get("/flows/orders").status_code == 200
    assert c.post("/settings", data={"section": "watch", "watch_dir": str(tmp_path / "etl"),
                                     "interval_seconds": "30", "recheck_seconds": "300",
                                     "stale_minutes": "5"}).status_code == 302
    assert st.get("interval_seconds") == 30
    r = c.post("/settings", data={"section": "watch", "interval_seconds": "1"}, follow_redirects=True)
    assert b"between 5 and 3600" in r.data
    assert c.post("/scheduler/pause").status_code == 302 and st.get("scheduler_paused") is True


# Manual upload + Automatic/Manual mode switch --------------------------------
import io  # noqa: E402


def csv_bytes(header, rows):
    return ("\n".join([",".join(header)] + [",".join(map(str, r)) for r in rows]) + "\n").encode()


def upload_app(tmp_path):
    app = create_app(str(tmp_path / "up.db"))
    app.extensions["settings"].update({"watch_dir": str(tmp_path / "etl")})
    return app, app.test_client()


def test_upload_pair_is_checked_immediately(tmp_path):
    app, c = upload_app(tmp_path)
    raw = csv_bytes(["id", "v"], [[i, "x"] for i in range(100)])
    tr = csv_bytes(["id", "v"], [[i, "" if i < 20 else "x"] for i in range(80)])
    r = c.post("/upload", data={"name": "sales", "raw": (io.BytesIO(raw), "a.csv"),
                                "transformed": (io.BytesIO(tr), "b.csv")}, content_type="multipart/form-data")
    assert r.status_code == 302 and r.headers["Location"].endswith("/flows/sales")
    assert (tmp_path / "etl" / "raw" / "sales.csv").exists() and (tmp_path / "etl" / "transformed" / "sales.csv").exists()
    f = c.get("/api/flows/sales").get_json()
    assert [s["stage"] for s in f["stages"]] == ["extract", "transform"]
    assert f["stages"][0]["status"] == "Healthy" and f["stages"][1]["status"] == "Critical"   # 25% missing


def test_upload_single_file_uses_file_name(tmp_path):
    app, c = upload_app(tmp_path)
    r = c.post("/upload", data={"raw": (io.BytesIO(csv_bytes(["id"], [[1], [2]])), "My Orders.csv")},
               content_type="multipart/form-data")
    assert r.status_code == 302 and "/flows/My_Orders" in r.headers["Location"]


def test_upload_rejects_bad_input(tmp_path):
    app, c = upload_app(tmp_path)
    assert c.post("/upload", data={}, content_type="multipart/form-data").status_code == 400
    r = c.post("/upload", data={"raw": (io.BytesIO(b"hello"), "notes.txt")}, content_type="multipart/form-data")
    assert r.status_code == 400 and b"not a .csv" in r.data
    r = c.post("/upload", data={"raw": (io.BytesIO(b""), "empty.csv")}, content_type="multipart/form-data")
    assert r.status_code == 400
    r = c.post("/upload", data={"name": "../../etc", "raw": (io.BytesIO(csv_bytes(["id"], [[1]])), "x.csv")},
               content_type="multipart/form-data")
    assert r.status_code == 302 and not (tmp_path / "etc.csv").exists()          # path tricks are stripped
    assert c.get("/upload").status_code == 200


def test_mode_switch(tmp_path):
    app, c = upload_app(tmp_path)
    w = app.extensions["watcher"]
    w.start()
    try:
        assert c.get("/api/live").get_json()["mode"] == "automatic" and w.running
        assert c.post("/mode", data={"mode": "upload"}).status_code == 302
        d = c.get("/api/live").get_json()
        assert d["mode"] == "upload" and not d["running"]
        assert b"Manual upload" in c.get("/").data
        c.post("/mode", data={"mode": "automatic"})
        assert w.running
        assert c.post("/mode", data={"mode": "nonsense"}).status_code == 400
    finally:
        w.stop()


# Diagnosis, run tracking, charts and reports ------------------------------------
from monitor.diagnosis import diagnose_flow  # noqa: E402


def _sim(tmp_path, *args):
    import subprocess
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    subprocess.run([sys.executable, os.path.join(root, "simulate_etl.py"), "--dir", str(tmp_path / "etl"),
                    "--once", *args], check=True, stdout=subprocess.DEVNULL)
    time.sleep(0.02)


def _warm(tmp_path, w, n=5):
    for i in range(n):
        _sim(tmp_path, "--seed", str(i), "--fault-rate", "0")
        w.scan()


@pytest.mark.parametrize("fault,stage,words", [
    ("nulls", "transform", "emptied the 'customer_id' column"),
    ("duplicates", "transform", "created duplicate rows"),
    ("lost_rows", "transform", "Transform lost rows"),
    ("schema", "transform", "renamed to 'total'"),
    ("raw_drop", "extract", "source sent far fewer rows"),
    ("slow", "transform", "slower than usual"),
    ("job_failed", "transform", "run failed"),
])
def test_diagnosis_explains_each_fault(tmp_path, fault, stage, words):
    db, _, w, flows = make_watcher(tmp_path)
    _warm(tmp_path, w)
    _sim(tmp_path, "--fault", fault, "--seed", "9")
    w.scan()
    d = diagnose_flow(flows.summary("orders"), db)
    first = d["findings"][0]
    assert first["stage"] == stage and words in first["title"], d["findings"]
    assert first["what"] and first["cause"] and first["fix"]
    assert d["broken_since"] and d["last_healthy"]


def test_diagnosis_job_stopped_when_everything_is_stale(tmp_path):
    db, st, w, flows = make_watcher(tmp_path)
    _warm(tmp_path, w, 2)
    old = time.time() - 3600
    for sub in ("raw", "transformed"):
        for f in (tmp_path / "etl" / sub).iterdir():
            os.utime(f, (old, old))
    w.scan(force=True)
    d = diagnose_flow(flows.summary("orders"), db)
    assert d["findings"][0]["title"] == "The ETL job seems to have stopped"


def test_runs_log_is_read_once_and_feeds_checks(tmp_path):
    db, _, w, _ = make_watcher(tmp_path)
    _warm(tmp_path, w, 3)
    n = len(db.list_stage_runs("orders"))
    assert n == 6                               # extract + transform, 3 rounds
    w.scan()
    assert len(db.list_stage_runs("orders")) == n   # not re-read
    (tmp_path / "etl" / "runs.log").open("a").write('{"pipeline": "orders", "stage": "transform", "status": "nope"}\nnot json\n')
    w.scan()
    assert len(db.list_stage_runs("orders")) == n   # bad lines ignored


def test_stage_run_api(tmp_path):
    app = create_app(str(tmp_path / "r.db"))
    c = app.test_client()
    assert c.post("/api/flows/sales/runs", json={"stage": "load", "status": "failed", "duration_ms": 900,
                                                  "message": "disk full"}).status_code == 201
    assert c.post("/api/flows/sales/runs", json={"stage": "publish"}).status_code == 400
    assert app.extensions["db"].last_stage_run("sales", "load")["message"] == "disk full"


def test_charts_and_reports(tmp_path):
    app, c = upload_app(tmp_path)
    w = app.extensions["watcher"]
    _warm(tmp_path, w, 4)
    _sim(tmp_path, "--fault", "nulls", "--seed", "3")
    w.scan()
    d = c.get("/api/flows/orders/charts").get_json()
    assert set(d["series"]) == {"extract", "transform"} and len(d["series"]["transform"]) == 5
    assert d["series"]["transform"][-1]["missing_pct"] > 5 and d["runs"]
    assert sum(d["distribution"]["transform"].values()) == 5
    flow_page = c.get("/flows/orders").data
    assert b"What went wrong" in flow_page and b"chart-data" in flow_page
    home = c.get("/").data
    assert b"list-table" in home and b"emptied the" in home
    r = c.get("/report.pdf")
    assert r.status_code == 200 and r.data[:4] == b"%PDF" and "attachment" in r.headers["Content-Disposition"]
    r = c.get("/report.csv?flow=orders")
    lines = r.data.decode().splitlines()
    assert lines[0].startswith("pipeline,stage,checked_at") and len(lines) == 11
    assert c.get("/report.pdf?flow=nope").status_code == 404


def test_mailtrap_request_sends_user_agent(monkeypatch):
    import urllib.request
    from monitor import notify
    seen = {}

    class Resp:
        status = 200

        def read(self):
            return b'{"success": true}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(req, timeout=0):
        seen.update(dict(req.header_items()))
        return Resp()

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    assert notify._http_post(notify.MAILTRAP_URL, {}, {"Authorization": "Bearer x"})[0] == 200
    assert seen.get("User-agent", "").startswith("PipelineHealthMonitor")


def test_resend_failed_email(tmp_path, monkeypatch):
    from monitor.notify import MailtrapProvider
    mailtrap_env(monkeypatch)
    app = create_app(str(tmp_path / "rs.db"))
    db, st = app.extensions["db"], app.extensions["settings"]
    st.update({"email_enabled": True, "email_recipients": "me@example.com"})
    pid = PipelineManager(db).register("p", "csv", "x.csv").id
    nid = db.insert_notification(pid, None, "Critical", "x")
    db.set_email_status(nid, 'failed: {"type":"https://developers.cloudflare.com/...error-1010"}')
    http = FakeMailtrap()
    app.extensions["notifier"]._provider = MailtrapProvider(http)
    c = app.test_client()
    assert b"Resend" in c.get("/notifications").data
    r = c.post(f"/notifications/{nid}/resend", follow_redirects=True)
    assert b"sent" in r.data and db.get_notification(nid)["email_status"] == "sent" and len(http.calls) == 1
