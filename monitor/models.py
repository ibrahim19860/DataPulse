"""Domain objects from the P2 class diagram: PipelineConfiguration,
PipelineOutput, HealthCheckResult, plus the per-check CheckOutcome."""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class HealthStatus(str, Enum):
    HEALTHY = "Healthy"
    WARNING = "Warning"
    CRITICAL = "Critical"
    SKIPPED = "Skipped"  # check not applicable (e.g. no baseline yet)

    @property
    def severity(self) -> int:
        return {"Skipped": 0, "Healthy": 1, "Warning": 2, "Critical": 3}[self.value]

    @staticmethod
    def worst(statuses) -> "HealthStatus":
        statuses = [s for s in statuses if s != HealthStatus.SKIPPED]
        if not statuses:
            return HealthStatus.HEALTHY
        return max(statuses, key=lambda s: s.severity)


# Default thresholds; every pipeline can override any of these (FR11).
DEFAULT_THRESHOLDS: dict[str, Any] = {
    "row_count_variation_pct": 20.0,   # % change vs. previous run => Warning; 2x => Critical
    "min_row_count": 1,                # fewer rows than this => Critical
    "missing_value_pct": 5.0,          # % NULLs in any column => Warning; 2x => Critical
    "duplicate_pct": 0.0,              # % duplicate rows tolerated before Warning
    "duplicate_key_columns": [],       # empty => whole-row duplicates
    "freshness_max_age_hours": 24.0,   # older => Warning; 2x => Critical
    "timestamp_column": "",            # empty => use file modification time
    "slow_run_factor": 2.0,            # a run this many times slower than usual => Warning; 2x that => Critical
}

ALL_CHECKS = ["execution", "row_count", "missing_values", "duplicates", "schema", "freshness", "run_duration"]

# ETL stages, in the order data flows through them.
STAGES = ["extract", "transform", "load"]


@dataclass
class PipelineConfiguration:
    id: int | None
    name: str
    description: str
    source_type: str              # "csv" or "sqlite"
    source_path: str
    table_name: str = ""          # only for sqlite sources
    flow: str = ""                # end-to-end pipeline this stage belongs to ("" = standalone)
    stage: str = ""               # "extract" | "transform" | "load" | ""
    enabled_checks: list[str] = field(default_factory=lambda: list(ALL_CHECKS))
    thresholds: dict[str, Any] = field(default_factory=lambda: dict(DEFAULT_THRESHOLDS))
    expected_schema: dict[str, str] | None = None   # column -> type baseline
    created_at: str = ""

    def threshold(self, key: str):
        return self.thresholds.get(key, DEFAULT_THRESHOLDS.get(key))


@dataclass
class PipelineOutput:
    """The data and metadata of a pipeline run being checked."""
    columns: list[str]
    rows: list[dict[str, Any]]           # values already normalised: NULL -> None
    last_modified: datetime | None = None

    @property
    def row_count(self) -> int:
        return len(self.rows)


@dataclass
class CheckOutcome:
    check: str
    status: HealthStatus
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self):
        d = asdict(self)
        d["status"] = self.status.value
        return d


@dataclass
class HealthCheckResult:
    pipeline_id: int
    status: HealthStatus
    outcomes: list[CheckOutcome]
    row_count: int | None
    duration_ms: int
    checked_at: str = field(default_factory=lambda: now_iso())
    id: int | None = None

    @property
    def issues(self) -> list[CheckOutcome]:
        return [o for o in self.outcomes if o.status in (HealthStatus.WARNING, HealthStatus.CRITICAL)]

    def to_dict(self):
        return {
            "id": self.id,
            "pipeline_id": self.pipeline_id,
            "status": self.status.value,
            "row_count": self.row_count,
            "duration_ms": self.duration_ms,
            "checked_at": self.checked_at,
            "outcomes": [o.to_dict() for o in self.outcomes],
            "issues": [o.to_dict() for o in self.issues],
        }


def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()
