"""Database (data layer): persists configurations, executions, results and
notifications in SQLite so everything survives a restart (NFR2)."""
from __future__ import annotations

import json
import sqlite3
import threading

from .models import (CheckOutcome, HealthCheckResult, HealthStatus, PipelineConfiguration, now_iso)

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipelines (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    description TEXT DEFAULT '',
    source_type TEXT NOT NULL,
    source_path TEXT NOT NULL,
    table_name TEXT DEFAULT '',
    flow TEXT NOT NULL DEFAULT '',
    stage TEXT NOT NULL DEFAULT '',
    enabled_checks TEXT NOT NULL,
    thresholds TEXT NOT NULL,
    expected_schema TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS executions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_id INTEGER NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('success','failed','running')),
    message TEXT DEFAULT '',
    reported_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS health_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_id INTEGER NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    row_count INTEGER,
    duration_ms INTEGER,
    outcomes TEXT NOT NULL,
    checked_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_results_pipeline ON health_results(pipeline_id, id DESC);
CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline_id INTEGER NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    result_id INTEGER REFERENCES health_results(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TEXT NOT NULL,
    is_read INTEGER NOT NULL DEFAULT 0,
    email_status TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS stage_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    flow TEXT NOT NULL,
    stage TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('success','failed','running')),
    duration_ms INTEGER,
    message TEXT DEFAULT '',
    reported_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runs_flow ON stage_runs(flow, stage, id DESC);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.executescript(SCHEMA)
        self._migrate()
        self._conn.commit()

    def _migrate(self):
        """Upgrade databases created before ETL stages existed."""
        cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(pipelines)")}
        for col in ("flow", "stage"):
            if col not in cols:
                self._conn.execute(f"ALTER TABLE pipelines ADD COLUMN {col} TEXT NOT NULL DEFAULT ''")
        self._conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_flow_stage ON pipelines(flow, stage) WHERE flow != ''")
        ncols = {r["name"] for r in self._conn.execute("PRAGMA table_info(notifications)")}
        if "email_status" not in ncols:
            self._conn.execute("ALTER TABLE notifications ADD COLUMN email_status TEXT NOT NULL DEFAULT ''")

    def _exec(self, sql, params=()):
        with self._lock:
            cur = self._conn.execute(sql, params)
            self._conn.commit()
            return cur

    def _all(self, sql, params=()):
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def _one(self, sql, params=()):
        with self._lock:
            return self._conn.execute(sql, params).fetchone()

    # ---- pipelines -------------------------------------------------------
    @staticmethod
    def _to_config(r) -> PipelineConfiguration:
        return PipelineConfiguration(
            id=r["id"], name=r["name"], description=r["description"] or "",
            source_type=r["source_type"], source_path=r["source_path"],
            table_name=r["table_name"] or "",
            flow=r["flow"] or "", stage=r["stage"] or "",
            enabled_checks=json.loads(r["enabled_checks"]),
            thresholds=json.loads(r["thresholds"]),
            expected_schema=json.loads(r["expected_schema"]) if r["expected_schema"] else None,
            created_at=r["created_at"])

    def insert_pipeline(self, c: PipelineConfiguration) -> int:
        cur = self._exec(
            "INSERT INTO pipelines (name, description, source_type, source_path, table_name, flow, stage,"
            " enabled_checks, thresholds, expected_schema, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (c.name, c.description, c.source_type, c.source_path, c.table_name, c.flow, c.stage,
             json.dumps(c.enabled_checks), json.dumps(c.thresholds),
             json.dumps(c.expected_schema) if c.expected_schema else None, c.created_at or now_iso()))
        return cur.lastrowid

    def update_pipeline(self, c: PipelineConfiguration):
        self._exec(
            "UPDATE pipelines SET name=?, description=?, source_type=?, source_path=?, table_name=?,"
            " flow=?, stage=?, enabled_checks=?, thresholds=?, expected_schema=? WHERE id=?",
            (c.name, c.description, c.source_type, c.source_path, c.table_name, c.flow, c.stage,
             json.dumps(c.enabled_checks), json.dumps(c.thresholds),
             json.dumps(c.expected_schema) if c.expected_schema else None, c.id))

    def delete_pipeline(self, pid: int):
        self._exec("DELETE FROM pipelines WHERE id=?", (pid,))

    def get_pipeline(self, pid: int) -> PipelineConfiguration | None:
        r = self._one("SELECT * FROM pipelines WHERE id=?", (pid,))
        return self._to_config(r) if r else None

    def get_pipeline_by_name(self, name: str):
        r = self._one("SELECT * FROM pipelines WHERE name=?", (name,))
        return self._to_config(r) if r else None

    def get_stage(self, flow: str, stage: str):
        r = self._one("SELECT * FROM pipelines WHERE flow=? AND stage=?", (flow, stage))
        return self._to_config(r) if r else None

    def list_flows(self) -> list[str]:
        return [r["flow"] for r in self._all("SELECT DISTINCT flow FROM pipelines WHERE flow != '' ORDER BY flow")]

    def list_pipelines(self) -> list[PipelineConfiguration]:
        return [self._to_config(r) for r in self._all("SELECT * FROM pipelines ORDER BY name")]

    # ---- executions ------------------------------------------------------
    def insert_execution(self, pid: int, status: str, message: str = "", reported_at: str | None = None) -> int:
        return self._exec("INSERT INTO executions (pipeline_id, status, message, reported_at) VALUES (?,?,?,?)",
                          (pid, status, message, reported_at or now_iso())).lastrowid

    def last_execution(self, pid: int):
        r = self._one("SELECT * FROM executions WHERE pipeline_id=? ORDER BY id DESC LIMIT 1", (pid,))
        return dict(r) if r else None

    # ---- stage runs (reported by the ETL job: status + how long it took) ----
    def insert_stage_run(self, flow, stage, status, duration_ms=None, message="", reported_at=None) -> int:
        return self._exec("INSERT INTO stage_runs (flow, stage, status, duration_ms, message, reported_at)"
                          " VALUES (?,?,?,?,?,?)", (flow, stage, status, duration_ms, message or "",
                                                     reported_at or now_iso())).lastrowid

    def last_stage_run(self, flow, stage):
        r = self._one("SELECT * FROM stage_runs WHERE flow=? AND stage=? ORDER BY id DESC LIMIT 1", (flow, stage))
        return dict(r) if r else None

    def recent_durations(self, flow, stage, limit=10) -> list[int]:
        return [r["duration_ms"] for r in self._all(
            "SELECT duration_ms FROM stage_runs WHERE flow=? AND stage=? AND status='success' AND duration_ms IS NOT NULL"
            " ORDER BY id DESC LIMIT ?", (flow, stage, limit))]

    def list_stage_runs(self, flow, limit=200):
        return [dict(r) for r in self._all(
            "SELECT * FROM (SELECT * FROM stage_runs WHERE flow=? ORDER BY id DESC LIMIT ?) ORDER BY id", (flow, limit))]

    def list_executions(self, pid: int, limit: int = 20):
        return [dict(r) for r in self._all(
            "SELECT * FROM executions WHERE pipeline_id=? ORDER BY id DESC LIMIT ?", (pid, limit))]

    # ---- health results --------------------------------------------------
    @staticmethod
    def _to_result(r) -> HealthCheckResult:
        outs = [CheckOutcome(o["check"], HealthStatus(o["status"]), o["message"], o.get("details", {}))
                for o in json.loads(r["outcomes"])]
        return HealthCheckResult(id=r["id"], pipeline_id=r["pipeline_id"], status=HealthStatus(r["status"]),
                                 outcomes=outs, row_count=r["row_count"], duration_ms=r["duration_ms"],
                                 checked_at=r["checked_at"])

    def insert_result(self, res: HealthCheckResult) -> int:
        cur = self._exec(
            "INSERT INTO health_results (pipeline_id, status, row_count, duration_ms, outcomes, checked_at)"
            " VALUES (?,?,?,?,?,?)",
            (res.pipeline_id, res.status.value, res.row_count, res.duration_ms,
             json.dumps([o.to_dict() for o in res.outcomes], default=str), res.checked_at))
        return cur.lastrowid

    def get_result(self, rid: int):
        r = self._one("SELECT * FROM health_results WHERE id=?", (rid,))
        return self._to_result(r) if r else None

    def latest_result(self, pid: int):
        r = self._one("SELECT * FROM health_results WHERE pipeline_id=? ORDER BY id DESC LIMIT 1", (pid,))
        return self._to_result(r) if r else None

    def previous_row_count(self, pid: int):
        r = self._one("SELECT row_count FROM health_results WHERE pipeline_id=? AND row_count IS NOT NULL"
                      " ORDER BY id DESC LIMIT 1", (pid,))
        return r["row_count"] if r else None

    def recent_row_counts(self, pid: int, limit: int = 5) -> list[int]:
        return [r["row_count"] for r in self._all(
            "SELECT row_count FROM health_results WHERE pipeline_id=? AND row_count IS NOT NULL"
            " ORDER BY id DESC LIMIT ?", (pid, limit))]

    def list_results(self, pid: int, limit: int = 50):
        return [self._to_result(r) for r in self._all(
            "SELECT * FROM health_results WHERE pipeline_id=? ORDER BY id DESC LIMIT ?", (pid, limit))]

    # ---- notifications ---------------------------------------------------
    def insert_notification(self, pid, result_id, status, message) -> int:
        return self._exec(
            "INSERT INTO notifications (pipeline_id, result_id, status, message, created_at) VALUES (?,?,?,?,?)",
            (pid, result_id, status, message, now_iso())).lastrowid

    def list_notifications(self, unread_only=False, limit=100):
        sql = ("SELECT n.*, p.name AS pipeline_name FROM notifications n JOIN pipelines p ON p.id=n.pipeline_id"
               + (" WHERE n.is_read=0" if unread_only else "") + " ORDER BY n.id DESC LIMIT ?")
        return [dict(r) for r in self._all(sql, (limit,))]

    def get_notification(self, nid):
        r = self._one("SELECT n.*, p.name AS pipeline_name FROM notifications n JOIN pipelines p"
                      " ON p.id=n.pipeline_id WHERE n.id=?", (nid,))
        return dict(r) if r else None

    def mark_notification_read(self, nid):
        self._exec("UPDATE notifications SET is_read=1 WHERE id=?", (nid,))

    def mark_all_read(self):
        self._exec("UPDATE notifications SET is_read=1 WHERE is_read=0")

    def unread_count(self) -> int:
        return self._one("SELECT COUNT(*) AS c FROM notifications WHERE is_read=0")["c"]

    def set_email_status(self, nid: int, status: str):
        self._exec("UPDATE notifications SET email_status=? WHERE id=?", (status, nid))

    def emails_sent_since(self, iso: str) -> int:
        return self._one("SELECT COUNT(*) AS c FROM notifications WHERE email_status='sent' AND created_at >= ?",
                         (iso,))["c"]

    # ---- live-update marker ----------------------------------------------
    def change_marker(self) -> str:
        """Changes whenever a new result, notification or pipeline appears."""
        r = self._one("SELECT (SELECT IFNULL(MAX(id),0) FROM health_results) AS r,"
                      " (SELECT IFNULL(MAX(id),0) FROM notifications) AS n,"
                      " (SELECT COUNT(*) FROM pipelines) AS p,"
                      " (SELECT COUNT(*) FROM notifications WHERE is_read=0) AS u")
        return f"{r['r']}-{r['n']}-{r['p']}-{r['u']}"

    # ---- settings ----------------------------------------------------------
    def get_setting(self, key: str):
        r = self._one("SELECT value FROM settings WHERE key=?", (key,))
        return json.loads(r["value"]) if r else None

    def set_setting(self, key: str, value):
        self._exec("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                   (key, json.dumps(value)))
