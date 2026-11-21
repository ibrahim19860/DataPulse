"""Strategy pattern (P2 §3.2): every health check implements HealthCheck.

To add a new check (NFR4 Maintainability), create a subclass, give it a
unique `name`, and decorate it with @register. No existing check changes."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from ..models import CheckOutcome, PipelineConfiguration, PipelineOutput

CHECK_REGISTRY: dict[str, type["HealthCheck"]] = {}


def register(cls):
    CHECK_REGISTRY[cls.name] = cls
    return cls


@dataclass
class CheckContext:
    """Extra information some checks need beyond the output itself."""
    previous_row_count: int | None = None   # the usual row count: median of recent checks
    baseline_runs: int = 0                  # how many past checks that median is based on
    last_execution: dict[str, Any] | None = None
    recent_durations: list[int] | None = None     # earlier successful run durations (ms), newest first


class HealthCheck(ABC):
    name: str = ""
    label: str = ""

    @abstractmethod
    def execute(self, output: PipelineOutput, config: PipelineConfiguration,
                ctx: CheckContext) -> CheckOutcome: ...
