"""Builds the data behind the trend charts (served as JSON, drawn by static/charts.js)."""
from __future__ import annotations

from collections import Counter
from datetime import datetime

from .database import Database


def _point(r):
    out = {o.check: o for o in r.outcomes}
    miss = out.get("missing_values")
    dup = out.get("duplicates")
    per_col = (miss.details or {}).get("per_column_pct", {}) if miss else {}
    return {
        "t": r.checked_at,
        "status": r.status.value,
        "rows": r.row_count,
        "missing_pct": max(per_col.values()) if per_col else None,
        "missing_col": max(per_col, key=per_col.get) if per_col else None,
        "dup_pct": (dup.details or {}).get("duplicate_pct") if dup else None,
        "check_ms": r.duration_ms,
        "issues": [o.check for o in r.issues],
        "id": r.id,
    }


def stage_series(db: Database, stages: list[tuple[str, int]], flow: str | None, limit: int = 60) -> dict:
    """stages: [(label, pipeline_id)]. Returns everything the five charts need."""
    series, dist = {}, {}
    for label, pid in stages:
        results = list(reversed(db.list_results(pid, limit)))      # oldest -> newest
        series[label] = [_point(r) for r in results]
        c = Counter(r.status.value for r in results)
        dist[label] = {s: c.get(s, 0) for s in ("Healthy", "Warning", "Critical")}
    runs = []
    if flow:
        for r in db.list_stage_runs(flow, limit * 3):
            runs.append({"t": r["reported_at"], "stage": r["stage"], "status": r["status"],
                         "duration_ms": r["duration_ms"], "message": r["message"]})
    return {"series": series, "distribution": dist, "runs": runs, "limit": limit}


def overview(db: Database, items: list[dict], limit: int = 30) -> dict:
    """Dashboard: per pipeline, the overall status of its recent checks (worst stage per scan)."""
    lanes, totals = [], Counter()
    for it in items:
        pids = ([(st["stage"], st["pipeline"].id) for st in it["stages"]] if it["kind"] == "flow"
                else [("", it["pipeline"].id)])
        name = it["name"] if it["kind"] == "flow" else it["pipeline"].name
        results = sorted((r for _, pid in pids for r in db.list_results(pid, limit)), key=lambda r: r.checked_at)
        rank = {"Healthy": 0, "Warning": 1, "Critical": 2}
        cells, start = [], None
        for r in results:                    # checks within 5 s of each other belong to the same scan
            t = datetime.fromisoformat(r.checked_at)
            totals[r.status.value] += 1
            if start is not None and (t - start).total_seconds() <= 5:
                if rank[r.status.value] > rank[cells[-1]["status"]]:
                    cells[-1]["status"] = r.status.value
                continue
            start = t
            cells.append({"t": r.checked_at, "status": r.status.value})
        cells = cells[-limit:]
        lanes.append({"name": name, "cells": cells})
    return {"lanes": lanes, "totals": {s: totals.get(s, 0) for s in ("Healthy", "Warning", "Critical")}}
