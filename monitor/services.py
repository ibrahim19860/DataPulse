"""Application layer (P2 §2.3): PipelineManager, QualityCheckEngine,
HealthCheckService and AlertService."""
from __future__ import annotations

import statistics
import time
from typing import Any

from .checks import CHECK_REGISTRY, CheckContext, infer_schema
from .database import Database
from .datasource import DataSourceError, PipelineDataSource
from .models import (ALL_CHECKS, DEFAULT_THRESHOLDS, STAGES, CheckOutcome, HealthCheckResult,
                     HealthStatus, PipelineConfiguration, PipelineOutput, now_iso)


class ValidationError(ValueError):
    pass


# ---------------------------------------------------------------------------
class PipelineManager:
    """FR1 registration + FR11 threshold configuration."""

    def __init__(self, db: Database):
        self.db = db

    def register(self, name: str, source_type: str, source_path: str, description: str = "",
                 table_name: str = "", enabled_checks=None, thresholds=None,
                 capture_schema: bool = True, flow: str = "", stage: str = "") -> PipelineConfiguration:
        flow, stage = self._clean_stage(flow, stage)
        name = (name or "").strip()
        if not name and flow:
            name = f"{flow} – {stage.capitalize()}"
        if not name:
            raise ValidationError("Pipeline name is required.")
        if self.db.get_pipeline_by_name(name):
            raise ValidationError(f"A pipeline named '{name}' already exists.")
        if source_type not in ("csv", "sqlite"):
            raise ValidationError("Source type must be 'csv' or 'sqlite'.")
        if not (source_path or "").strip():
            raise ValidationError("Source path is required.")
        if source_type == "sqlite" and not (table_name or "").strip():
            raise ValidationError("Table name is required for a SQLite source.")
        if flow and self.db.get_stage(flow, stage):
            raise ValidationError(f"'{flow}' already has a {stage} stage.")
        cfg = PipelineConfiguration(
            id=None, name=name, description=(description or "").strip(), source_type=source_type,
            source_path=source_path.strip(), table_name=(table_name or "").strip(), flow=flow, stage=stage,
            enabled_checks=self._clean_checks(enabled_checks) if enabled_checks is not None else list(ALL_CHECKS),
            thresholds=self._clean_thresholds(thresholds or {}), created_at=now_iso())
        if capture_schema:
            try:
                cfg.expected_schema = infer_schema(PipelineDataSource.for_config(cfg).load())
            except DataSourceError:
                cfg.expected_schema = None  # captured on first successful check instead
        cfg.id = self.db.insert_pipeline(cfg)
        return cfg

    def configure(self, pid: int, enabled_checks=None, thresholds=None, **fields) -> PipelineConfiguration:
        cfg = self.get(pid)
        if enabled_checks is not None:
            cfg.enabled_checks = self._clean_checks(enabled_checks)
        if thresholds is not None:
            cfg.thresholds = self._clean_thresholds({**cfg.thresholds, **thresholds})
        for k in ("description", "source_path", "table_name"):
            if fields.get(k) is not None:
                setattr(cfg, k, str(fields[k]).strip())
        if fields.get("flow") is not None or fields.get("stage") is not None:
            flow, stage = self._clean_stage(fields.get("flow", cfg.flow), fields.get("stage", cfg.stage))
            other = self.db.get_stage(flow, stage) if flow else None
            if other and other.id != cfg.id:
                raise ValidationError(f"'{flow}' already has a {stage} stage.")
            cfg.flow, cfg.stage = flow, stage
        self.db.update_pipeline(cfg)
        return cfg

    def reset_schema_baseline(self, pid: int) -> PipelineConfiguration:
        cfg = self.get(pid)
        cfg.expected_schema = infer_schema(PipelineDataSource.for_config(cfg).load())
        self.db.update_pipeline(cfg)
        return cfg

    def get(self, pid: int) -> PipelineConfiguration:
        cfg = self.db.get_pipeline(pid)
        if not cfg:
            raise LookupError(f"Pipeline {pid} not found.")
        return cfg

    def list(self):
        return self.db.list_pipelines()

    def delete(self, pid: int):
        self.get(pid)
        self.db.delete_pipeline(pid)

    def record_execution(self, pid: int, status: str, message: str = ""):
        self.get(pid)
        if status not in ("success", "failed", "running"):
            raise ValidationError("Execution status must be success, failed or running.")
        return self.db.insert_execution(pid, status, message)

    @staticmethod
    def _clean_stage(flow, stage):
        flow, stage = (flow or "").strip(), (stage or "").strip().lower()
        if stage and stage not in STAGES:
            raise ValidationError("Stage must be extract, transform or load.")
        if bool(flow) != bool(stage):
            raise ValidationError("To use stages, give both the pipeline name and the stage.")
        return flow, stage

    @staticmethod
    def _clean_checks(checks) -> list[str]:
        unknown = [c for c in checks if c not in CHECK_REGISTRY]
        if unknown:
            raise ValidationError(f"Unknown check(s): {', '.join(unknown)}")
        return [c for c in CHECK_REGISTRY if c in checks]

    @staticmethod
    def _clean_thresholds(t: dict[str, Any]) -> dict[str, Any]:
        out = dict(DEFAULT_THRESHOLDS)
        for key, val in t.items():
            if key not in DEFAULT_THRESHOLDS:
                continue
            default = DEFAULT_THRESHOLDS[key]
            try:
                if isinstance(default, list):
                    if isinstance(val, str):
                        val = [v.strip() for v in val.split(",") if v.strip()]
                    out[key] = list(val)
                elif isinstance(default, str):
                    out[key] = str(val).strip()
                elif isinstance(default, int) and not isinstance(default, bool):
                    out[key] = int(float(val))
                else:
                    out[key] = float(val)
            except (TypeError, ValueError):
                raise ValidationError(f"Invalid value for {key}: {val!r}")
            if isinstance(out[key], (int, float)) and out[key] < 0:
                raise ValidationError(f"{key} cannot be negative.")
        return out


# ---------------------------------------------------------------------------
class QualityCheckEngine:
    """Runs whichever HealthCheck strategies a pipeline has enabled.
    It never needs to know how an individual check works."""

    def run(self, output: PipelineOutput, config: PipelineConfiguration, ctx: CheckContext) -> list[CheckOutcome]:
        outcomes = []
        for name in config.enabled_checks:
            check = CHECK_REGISTRY[name]()
            try:
                outcomes.append(check.execute(output, config, ctx))
            except Exception as e:  # one broken check must not stop the others
                outcomes.append(CheckOutcome(name, HealthStatus.CRITICAL, f"Check could not be completed: {e}"))
        return outcomes


# ---------------------------------------------------------------------------
class AlertService:
    """FR12: records a notification when a pipeline is Warning or Critical.
    Only alerts on a new problem or a change in status, to avoid alert spam."""

    def __init__(self, db: Database, notifier=None):
        self.db = db
        self.notifier = notifier   # e.g. EmailNotifier; anything with .notify(notification_id)

    def raise_alert(self, pipeline_id: int, result_id, status: str, message: str) -> int:
        nid = self.db.insert_notification(pipeline_id, result_id, status, message)
        if self.notifier:
            try:
                self.notifier.notify(nid)
            except Exception:  # an email problem must never stop monitoring
                self.db.set_email_status(nid, "failed")
        return nid

    def evaluate(self, cfg: PipelineConfiguration, result: HealthCheckResult, previous: HealthCheckResult | None):
        if result.status not in (HealthStatus.WARNING, HealthStatus.CRITICAL):
            return None
        prev_issues = {(o.check, o.status) for o in previous.issues} if previous else set()
        cur_issues = {(o.check, o.status) for o in result.issues}
        if previous and previous.status == result.status and cur_issues == prev_issues:
            return None
        def sentence(text):
            return text if text.rstrip().endswith((".", "!", "?")) else text.rstrip() + "."
        summary = " ".join(sentence(f"{CHECK_REGISTRY[o.check].label}: {o.message}" if o.check in CHECK_REGISTRY
                                    else o.message) for o in result.issues)
        msg = f"{cfg.name} is {result.status.value}. {summary}"
        return self.raise_alert(cfg.id, result.id, result.status.value, msg)


# ---------------------------------------------------------------------------
class HealthCheckService:
    """Coordinates a health check (P2 Fig 4): load config + data, run the
    engine, classify overall status (FR8), save (FR10), alert (FR12)."""

    def __init__(self, db: Database, engine: QualityCheckEngine | None = None, alerts: AlertService | None = None):
        self.db = db
        self.engine = engine or QualityCheckEngine()
        self.alerts = alerts or AlertService(db)

    def run(self, pid: int) -> HealthCheckResult:
        cfg = self.db.get_pipeline(pid)
        if not cfg:
            raise LookupError(f"Pipeline {pid} not found.")
        start = time.perf_counter()
        previous = self.db.latest_result(pid)
        recent = self.db.recent_row_counts(pid, 5)
        ctx = CheckContext(previous_row_count=int(statistics.median(recent)) if recent else None,
                           baseline_runs=len(recent), last_execution=self._last_run(cfg),
                           recent_durations=self.db.recent_durations(cfg.flow, cfg.stage, 11) if cfg.flow else [])
        row_count = None
        try:
            output = PipelineDataSource.for_config(cfg).load()
            row_count = output.row_count
            outcomes = self.engine.run(output, cfg, ctx)
            if cfg.expected_schema is None:  # first successful read becomes the baseline
                cfg.expected_schema = infer_schema(output)
                self.db.update_pipeline(cfg)
        except DataSourceError as e:
            outcomes = [CheckOutcome("data_source", HealthStatus.CRITICAL,
                                     f"Pipeline output unavailable — checks could not be completed. {e}")]
            if "execution" in cfg.enabled_checks:
                outcomes += self.engine.run(PipelineOutput([], []), _only(cfg, "execution"), ctx)
        status = HealthStatus.worst(o.status for o in outcomes)
        result = HealthCheckResult(pipeline_id=pid, status=status, outcomes=outcomes, row_count=row_count,
                                   duration_ms=int((time.perf_counter() - start) * 1000))
        result.id = self.db.insert_result(result)
        self.alerts.evaluate(cfg, result, previous)
        return result

    def _last_run(self, cfg):
        """Newest run reported for this pipeline: by id (executions) or by pipeline + stage (stage_runs)."""
        runs = [r for r in (self.db.last_execution(cfg.id),
                            self.db.last_stage_run(cfg.flow, cfg.stage) if cfg.flow else None) if r]
        return max(runs, key=lambda r: r["reported_at"]) if runs else None

    def run_all(self) -> list[HealthCheckResult]:
        return [self.run(p.id) for p in self.db.list_pipelines()]


def _only(cfg: PipelineConfiguration, check: str) -> PipelineConfiguration:
    from dataclasses import replace
    return replace(cfg, enabled_checks=[check])


# ---------------------------------------------------------------------------
class FlowMonitor:
    """Groups the Extract, Transform and Load stages of one pipeline, finds
    the first stage with problems, and compares row counts between stages
    (a "handoff"), which catches rows lost or multiplied between steps."""

    def __init__(self, db: Database, health: HealthCheckService):
        self.db = db
        self.health = health

    def names(self) -> list[str]:
        return self.db.list_flows()

    def stages(self, flow: str) -> list[PipelineConfiguration]:
        order = {s: i for i, s in enumerate(STAGES)}
        return sorted((p for p in self.db.list_pipelines() if p.flow == flow), key=lambda p: order[p.stage])

    def run(self, flow: str) -> list[HealthCheckResult]:
        stages = self.stages(flow)
        if not stages:
            raise LookupError(f"Pipeline '{flow}' has no stages.")
        return [self.health.run(p.id) for p in stages]

    def summary(self, flow: str) -> dict | None:
        stages = []
        for p in self.stages(flow):
            latest = self.db.latest_result(p.id)
            stages.append({"stage": p.stage, "pipeline": p, "latest": latest,
                           "status": latest.status.value if latest else "Not checked",
                           "issues": latest.issues if latest else []})
        if not stages:
            return None
        handoffs = [self._handoff(a, b) for a, b in zip(stages, stages[1:])]
        checked = [st for st in stages if st["latest"]]
        statuses = [st["latest"].status for st in checked] + [h["status"] for h in handoffs if h]
        status = HealthStatus.worst(statuses).value if checked else "Not checked"
        first = next((st for st in stages if st["status"] in ("Warning", "Critical")), None)
        if first is None:
            bad = next((h for h in handoffs if h and h["status"] != HealthStatus.HEALTHY), None)
            first = next(st for st in stages if st["stage"] == bad["to"]) if bad else None
        last = max((st["latest"].checked_at for st in checked), default=None)
        return {"name": flow, "stages": stages, "handoffs": handoffs, "status": status,
                "first_problem": first, "last_checked": last,
                "missing": [s for s in STAGES if s not in {st["stage"] for st in stages}]}

    @staticmethod
    def _handoff(a: dict, b: dict) -> dict | None:
        ra = a["latest"].row_count if a["latest"] else None
        rb = b["latest"].row_count if b["latest"] else None
        if ra is None or rb is None:
            return None
        change = 0.0 if ra == rb else ((rb - ra) / ra * 100 if ra else 100.0)
        A, B = a["stage"].capitalize(), b["stage"].capitalize()
        info = {"from": a["stage"], "to": b["stage"], "from_rows": ra, "to_rows": rb, "change_pct": round(change, 1)}
        if b["stage"] == "load":
            # Load should write exactly what Transform produced.
            if rb == ra:
                return {**info, "status": HealthStatus.HEALTHY, "message": f"{B} wrote all {rb:,} rows from {A}."}
            lost = abs(change) > 10
            verb = "lost" if rb < ra else "added"
            return {**info, "status": HealthStatus.CRITICAL if lost else HealthStatus.WARNING,
                    "message": f"{B} {verb} {abs(ra - rb):,} rows: {A} produced {ra:,}, {B} has {rb:,} ({change:+.1f}%)."}
        if rb > ra:
            return {**info, "status": HealthStatus.WARNING,
                    "message": f"{B} has {rb - ra:,} more rows than {A} ({change:+.1f}%). A join may be creating duplicates."}
        if change < -50:
            return {**info, "status": HealthStatus.WARNING,
                    "message": f"{B} dropped {ra - rb:,} of {ra:,} rows ({change:.1f}%). Check the filters."}
        msg = f"{A} {ra:,} → {B} {rb:,} rows" + (f" ({change:+.1f}%, filtered)." if rb < ra else ".")
        return {**info, "status": HealthStatus.HEALTHY, "message": msg}
