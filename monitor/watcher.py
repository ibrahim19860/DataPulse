"""FolderWatcher: the automated part of the monitor.

Every `interval_seconds` (APScheduler job) it:
  1. looks in <watch_dir>/raw and <watch_dir>/transformed for CSV files,
  2. registers each file it hasn't seen as a stage
       raw/orders.csv          -> pipeline "orders", Extract stage
       transformed/orders.csv  -> pipeline "orders", Transform stage
  3. runs the health checks on every file that changed since the last scan
     (and on unchanged files every `recheck_seconds`, so staleness is caught),
  4. compares rows between raw and transformed and raises an alert when that
     handoff goes wrong.
Results go to the database; the dashboard polls for changes and redraws.
"""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone

from apscheduler.schedulers.background import BackgroundScheduler

from .database import Database
from .datasource import resolve_path
from .models import HealthStatus, now_iso
from .services import AlertService, FlowMonitor, HealthCheckService, PipelineManager
from .settings import Settings

FOLDERS = {"raw": "extract", "transformed": "transform"}
AUTO_TAG = "Auto-added from "
WATCHED_CHECKS = ["execution", "row_count", "missing_values", "duplicates", "schema", "freshness", "run_duration"]
RUNS_LOG = "runs.log"   # optional JSON-lines file the ETL job appends one line per stage run to


class FolderWatcher:
    def __init__(self, db: Database, settings: Settings, manager: PipelineManager,
                 health: HealthCheckService, flows: FlowMonitor, alerts: AlertService):
        self.db, self.settings, self.manager = db, settings, manager
        self.health, self.flows, self.alerts = health, flows, alerts
        self._fingerprints: dict[int, tuple] = {}
        self._checked_at: dict[int, float] = {}
        self._handoff_state: dict[tuple, str] = {}
        self._lock = threading.Lock()
        self.scheduler: BackgroundScheduler | None = None
        self.last_scan: str | None = None
        self.last_summary = "Not scanned yet."
        self.last_error: str | None = None
        self.scan_count = 0

    # ----------------------------------------------------------- scheduling
    def start(self):
        if self.scheduler:
            return
        self.scheduler = BackgroundScheduler(daemon=True, timezone="UTC")
        self.scheduler.add_job(self.scan, "interval", id="scan", seconds=int(self.settings.get("interval_seconds")),
                               max_instances=1, coalesce=True, next_run_time=datetime.now(timezone.utc))
        self.scheduler.start(paused=bool(self.settings.get("scheduler_paused")))

    def stop(self):
        if self.scheduler:
            self.scheduler.shutdown(wait=False)
            self.scheduler = None

    def reschedule(self):
        if self.scheduler:
            self.scheduler.reschedule_job("scan", trigger="interval", seconds=int(self.settings.get("interval_seconds")))

    def pause(self):
        self.settings.update({"scheduler_paused": True})
        if self.scheduler:
            self.scheduler.pause()

    def resume(self):
        self.settings.update({"scheduler_paused": False})
        if self.scheduler:
            self.scheduler.resume()

    def set_mode(self, mode: str):
        """'automatic' = scan the folder on a schedule; 'upload' = scheduler off, check uploads on demand."""
        if mode == "automatic":
            self.resume()
        elif mode == "upload":
            self.pause()
        else:
            raise ValueError("Mode must be 'automatic' or 'upload'.")

    @property
    def mode(self) -> str:
        return "upload" if self.settings.get("scheduler_paused") else "automatic"

    @property
    def running(self) -> bool:
        return bool(self.scheduler) and not self.settings.get("scheduler_paused")

    def next_run(self) -> str | None:
        job = self.scheduler.get_job("scan") if self.scheduler else None
        return job.next_run_time.replace(microsecond=0).isoformat() if job and job.next_run_time else None

    def state(self) -> dict:
        return {"running": self.running, "started": bool(self.scheduler), "mode": self.mode,
                "last_scan": self.last_scan,
                "next_scan": self.next_run(), "summary": self.last_summary, "error": self.last_error,
                "interval_seconds": int(self.settings.get("interval_seconds")),
                "watch_dir": self.settings.get("watch_dir"), "scans": self.scan_count}

    # ----------------------------------------------------------------- scan
    def scan(self, force: bool = False) -> dict:
        """One pass over the watch folder. Safe to call by hand ("Scan now")."""
        with self._lock:
            try:
                watched = self.discover()
                new_runs = self.ingest_runs()
                recheck = int(self.settings.get("recheck_seconds"))
                checked, touched = 0, set()
                for p in watched:
                    fp = _fingerprint(resolve_path(p.source_path))
                    due = time.monotonic() - self._checked_at.get(p.id, -1e9) >= recheck
                    if force or fp != self._fingerprints.get(p.id) or due or (p.flow, p.stage) in new_runs:
                        self.health.run(p.id)
                        self._fingerprints[p.id] = fp
                        self._checked_at[p.id] = time.monotonic()
                        checked += 1
                        touched.add(p.flow)
                for flow in sorted(touched):
                    self._check_handoffs(flow)
                files = len(watched)
                self.last_summary = (f"Watching {files} file{'s' if files != 1 else ''}; "
                                     + (f"checked {checked} that changed." if checked else "no changes."))
                self.last_error = None
            except Exception as e:  # keep the scheduler alive, show the problem on the page
                self.last_error = f"{e.__class__.__name__}: {e}"
                self.last_summary = "Last scan failed."
                checked = 0
            self.last_scan = now_iso()
            self.scan_count += 1
            return {"checked": checked, "summary": self.last_summary, "error": self.last_error}

    def ingest_runs(self) -> set:
        """Read new lines from <watch_dir>/runs.log. Each line is JSON:
        {"pipeline": "orders", "stage": "transform", "status": "success", "duration_ms": 2300, "message": ""}
        Returns the (pipeline, stage) pairs that reported something new."""
        path = os.path.join(self.settings.watch_path(), RUNS_LOG)
        if not os.path.isfile(path):
            return set()
        st = os.stat(path)
        mark = self.db.get_setting("runs_log_mark") or {}
        offset = mark.get("offset", 0) if mark.get("path") == path and mark.get("inode") == st.st_ino else 0
        if st.st_size < offset:          # file was truncated or replaced
            offset = 0
        seen = set()
        with open(path, encoding="utf-8") as f:
            f.seek(offset)
            for line in f:
                if not line.endswith("\n"):   # half-written line: read it next time
                    break
                offset += len(line.encode("utf-8"))
                try:
                    r = json.loads(line)
                    flow, stage = str(r["pipeline"]), str(r["stage"]).lower()
                    status = str(r.get("status", "success")).lower()
                    if stage not in ("extract", "transform", "load") or status not in ("success", "failed", "running"):
                        continue
                    dur = r.get("duration_ms")
                    self.db.insert_stage_run(flow, stage, status, int(dur) if dur is not None else None,
                                             str(r.get("message", ""))[:500], r.get("finished_at"))
                    seen.add((flow, stage))
                except (ValueError, KeyError, TypeError):
                    continue
        self.db.set_setting("runs_log_mark", {"path": path, "inode": st.st_ino, "offset": offset})
        return seen

    def check_flow(self, flow: str) -> list:
        """Check one pipeline's files right now (used after an upload)."""
        with self._lock:
            results = []
            for p in self.discover():
                if p.flow != flow:
                    continue
                results.append(self.health.run(p.id))
                self._fingerprints[p.id] = _fingerprint(resolve_path(p.source_path))
                self._checked_at[p.id] = time.monotonic()
            self._check_handoffs(flow)
            return results

    def discover(self):
        """Register new CSVs in raw/ and transformed/; return every watched stage."""
        root = self.settings.watch_path()
        rel_root = self.settings.get("watch_dir")
        stale_h = round(int(self.settings.get("stale_minutes")) / 60, 4)
        watched = []
        for folder, stage in FOLDERS.items():
            d = os.path.join(root, folder)
            if not os.path.isdir(d):
                continue
            for fname in sorted(os.listdir(d)):
                if not fname.lower().endswith(".csv") or fname.startswith("."):
                    continue
                flow = os.path.splitext(fname)[0]
                source = os.path.join(rel_root, folder, fname)
                p = self.db.get_stage(flow, stage)
                if p is None:
                    p = self.manager.register(
                        "", "csv", source, flow=flow, stage=stage, description=AUTO_TAG + source,
                        enabled_checks=WATCHED_CHECKS, thresholds={"freshness_max_age_hours": stale_h})
                else:
                    changes = {}
                    if p.source_path != source:
                        changes["source_path"] = source
                    if p.description.startswith(AUTO_TAG) and p.thresholds.get("freshness_max_age_hours") != stale_h:
                        changes["thresholds"] = {"freshness_max_age_hours": stale_h}
                    if changes:
                        p = self.manager.configure(p.id, **changes)
                watched.append(p)
        return watched

    def _check_handoffs(self, flow: str):
        f = self.flows.summary(flow)
        if not f:
            return
        by_stage = {st["stage"]: st["pipeline"] for st in f["stages"]}
        for h in f["handoffs"]:
            if not h:
                continue
            key = (flow, h["to"])
            status = h["status"].value
            if status != self._handoff_state.get(key) and h["status"] in (HealthStatus.WARNING, HealthStatus.CRITICAL):
                self.alerts.raise_alert(by_stage[h["to"]].id, None, status,
                                        f"{flow}: rows between {h['from']} and {h['to']} look wrong. {h['message']}")
            self._handoff_state[key] = status


def _fingerprint(path: str):
    try:
        st = os.stat(path)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None
