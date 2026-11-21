"""Concrete strategies: one class per health check (FR2-FR7)."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone

from ..models import CheckOutcome, HealthStatus as S, PipelineConfiguration, PipelineOutput
from .base import CheckContext, HealthCheck, register
from .schema_infer import infer_schema, parse_datetime


@register
class ExecutionStatusCheck(HealthCheck):
    """FR2: uses the most recent execution reported by the pipeline."""
    name, label = "execution", "Execution Status"

    def execute(self, output, config, ctx):
        ex = ctx.last_execution
        if ex:
            ex = {**ex, "reported_at": str(ex["reported_at"]).replace("T", " ").replace("+00:00", " UTC")}
        if not ex:
            return CheckOutcome(self.name, S.SKIPPED, "No execution has been reported for this pipeline yet.")
        if ex["status"] == "failed":
            msg = f"Last run failed at {ex['reported_at']}"
            if ex.get("message"):
                msg += f": {ex['message']}"
            return CheckOutcome(self.name, S.CRITICAL, msg, {"execution": ex})
        if ex["status"] == "running":
            return CheckOutcome(self.name, S.WARNING, f"Pipeline still running (started {ex['reported_at']}).", {"execution": ex})
        return CheckOutcome(self.name, S.HEALTHY, f"Last run succeeded at {ex['reported_at']}.", {"execution": ex})


@register
class RowCountCheck(HealthCheck):
    """FR3: unexpected changes in record count. Compares with the usual count
    (median of the last 5 checks), so one bad batch doesn't make the next,
    normal batch look wrong too."""
    name, label = "row_count", "Row Count"

    def execute(self, output, config, ctx):
        n = output.row_count
        min_rows = int(config.threshold("min_row_count") or 0)
        details = {"row_count": n, "usual_row_count": ctx.previous_row_count, "based_on_checks": ctx.baseline_runs}
        if n < min_rows:
            return CheckOutcome(self.name, S.CRITICAL, f"Only {n} rows (minimum expected {min_rows}).", details)
        prev = ctx.previous_row_count
        if prev is None:
            return CheckOutcome(self.name, S.HEALTHY, f"{n} rows. No previous run to compare against yet.", details)
        if prev == 0:
            change = 100.0 if n else 0.0
        else:
            change = abs(n - prev) / prev * 100
        details["change_pct"] = round(change, 2)
        limit = float(config.threshold("row_count_variation_pct"))
        direction = "up" if n >= prev else "down"
        basis = (f"{prev:,} at the last check" if ctx.baseline_runs <= 1
                 else f"the usual {prev:,} (median of last {ctx.baseline_runs} checks)")
        msg = f"{n:,} rows, {direction} {change:.1f}% from {basis}. Limit {limit:g}%."
        if change > 2 * limit:
            return CheckOutcome(self.name, S.CRITICAL, msg, details)
        if change > limit:
            return CheckOutcome(self.name, S.WARNING, msg, details)
        return CheckOutcome(self.name, S.HEALTHY, msg, details)


@register
class NullValueCheck(HealthCheck):
    """FR4: missing / NULL values above the configured percentage."""
    name, label = "missing_values", "Missing Values"

    def execute(self, output, config, ctx):
        n = output.row_count
        if n == 0:
            return CheckOutcome(self.name, S.SKIPPED, "No rows to check.")
        limit = float(config.threshold("missing_value_pct"))
        per_col = {}
        for c in output.columns:
            nulls = sum(1 for r in output.rows if r.get(c) is None)
            per_col[c] = round(nulls / n * 100, 2)
        bad = {c: p for c, p in per_col.items() if p > limit}
        if not bad:
            return CheckOutcome(self.name, S.HEALTHY, f"All columns within {limit:g}% missing-value limit.", {"per_column_pct": per_col})
        worst = max(bad.values())
        status = S.CRITICAL if worst > 2 * limit else S.WARNING
        cols = ", ".join(f"{c} ({p:g}%)" for c, p in sorted(bad.items(), key=lambda x: -x[1]))
        return CheckOutcome(self.name, status, f"Columns over {limit:g}% missing: {cols}.", {"per_column_pct": per_col, "violations": bad})


@register
class DuplicateCheck(HealthCheck):
    """FR5: duplicate records (whole row, or on configured key columns)."""
    name, label = "duplicates", "Duplicate Records"

    def execute(self, output, config, ctx):
        n = output.row_count
        if n == 0:
            return CheckOutcome(self.name, S.SKIPPED, "No rows to check.")
        keys = [k for k in (config.threshold("duplicate_key_columns") or []) if k]
        missing = [k for k in keys if k not in output.columns]
        if missing:
            return CheckOutcome(self.name, S.WARNING, f"Key column(s) not in output: {', '.join(missing)}.")
        cols = keys or output.columns
        counts = Counter(tuple(r.get(c) for c in cols) for r in output.rows)
        dupes = sum(v - 1 for v in counts.values() if v > 1)
        pct = dupes / n * 100
        limit = float(config.threshold("duplicate_pct"))
        basis = f"key ({', '.join(keys)})" if keys else "full row"
        examples = [dict(zip(cols, k)) for k, v in counts.most_common(3) if v > 1]
        details = {"duplicate_rows": dupes, "duplicate_pct": round(pct, 2), "basis": basis, "examples": examples}
        if pct <= limit:
            msg = "No duplicate records." if dupes == 0 else f"{dupes} duplicate rows ({pct:.1f}%), within {limit:g}% limit."
            return CheckOutcome(self.name, S.HEALTHY, msg, details)
        status = S.CRITICAL if pct > max(2 * limit, 10) else S.WARNING
        return CheckOutcome(self.name, status, f"{dupes} duplicate rows by {basis} ({pct:.1f}%).", details)


@register
class SchemaCheck(HealthCheck):
    """FR6: columns removed/added or data types changed vs. the baseline."""
    name, label = "schema", "Schema"

    def execute(self, output, config, ctx):
        current = infer_schema(output)
        expected = config.expected_schema
        if not expected:
            return CheckOutcome(self.name, S.SKIPPED, "No baseline schema yet; it will be captured from this run.", {"current": current})
        removed = [c for c in expected if c not in current]
        added = [c for c in current if c not in expected]
        changed = {c: f"{expected[c]} → {current[c]}" for c in expected
                   if c in current and expected[c] != current[c]
                   and "unknown" not in (expected[c], current[c])
                   and {expected[c], current[c]} != {"integer", "float"}}
        details = {"expected": expected, "current": current, "removed": removed, "added": added, "type_changes": changed}
        parts = []
        if removed:
            parts.append(f"missing columns: {', '.join(removed)}")
        if added:
            parts.append(f"new columns: {', '.join(added)}")
        if changed:
            parts.append("type changes: " + ", ".join(f"{c} ({t})" for c, t in changed.items()))
        if not parts:
            return CheckOutcome(self.name, S.HEALTHY, f"Schema matches baseline ({len(expected)} columns).", details)
        status = S.CRITICAL if removed or changed else S.WARNING
        return CheckOutcome(self.name, status, "Schema changed — " + "; ".join(parts) + ".", details)


@register
class FreshnessCheck(HealthCheck):
    """FR7: data not updated within the expected time period."""
    name, label = "freshness", "Data Freshness"

    def execute(self, output, config, ctx):
        col = config.threshold("timestamp_column") or ""
        if col:
            if col not in output.columns:
                return CheckOutcome(self.name, S.WARNING, f"Timestamp column '{col}' not found in output.")
            stamps = [parse_datetime(r[col]) for r in output.rows if r.get(col) is not None]
            stamps = [t for t in stamps if t is not None]
            if not stamps:
                return CheckOutcome(self.name, S.WARNING, f"No parseable timestamps in '{col}'.")
            latest, basis = max(_aware(t) for t in stamps), f"latest '{col}' value"
        elif output.last_modified:
            latest, basis = output.last_modified, "source last-modified time"
        else:
            return CheckOutcome(self.name, S.SKIPPED, "No timestamp available to judge freshness.")
        age_h = (datetime.now(timezone.utc) - latest).total_seconds() / 3600
        limit = float(config.threshold("freshness_max_age_hours"))
        details = {"latest": latest.isoformat(), "age_hours": round(age_h, 2), "basis": basis}
        msg = f"Data is {_fmt_age(age_h)} old by {basis} (limit {limit:g}h)."
        if age_h > 2 * limit:
            return CheckOutcome(self.name, S.CRITICAL, msg, details)
        if age_h > limit:
            return CheckOutcome(self.name, S.WARNING, msg, details)
        return CheckOutcome(self.name, S.HEALTHY, msg, details)


def _aware(t: datetime) -> datetime:
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _fmt_age(h: float) -> str:
    if h < 1:
        return f"{max(h * 60, 0):.0f} min"
    if h < 48:
        return f"{h:.1f} h"
    return f"{h / 24:.1f} days"


@register
class RunDurationCheck(HealthCheck):
    """Flags a stage run that took much longer than usual (median of earlier runs).
    Added in v2 as a new Strategy class - no other check changed."""
    name, label = "run_duration", "Run Duration"

    def execute(self, output, config, ctx):
        runs = ctx.recent_durations or []
        ex = ctx.last_execution
        if not runs or not ex or ex.get("duration_ms") is None or ex.get("status") != "success":
            return CheckOutcome(self.name, S.SKIPPED, "No run durations reported yet.")
        last, earlier = runs[0], runs[1:]
        if len(earlier) < 3:
            return CheckOutcome(self.name, S.HEALTHY, f"Last run took {_fmt_ms(last)}. Need a few more runs to know what's usual.",
                                {"last_ms": last})
        import statistics
        usual = statistics.median(earlier)
        factor = float(config.threshold("slow_run_factor"))
        ratio = last / usual if usual else 1.0
        details = {"last_ms": last, "usual_ms": int(usual), "times_usual": round(ratio, 2)}
        msg = f"Last run took {_fmt_ms(last)}, {ratio:.1f}x the usual {_fmt_ms(usual)}."
        if ratio > 2 * factor:
            return CheckOutcome(self.name, S.CRITICAL, msg, details)
        if ratio > factor:
            return CheckOutcome(self.name, S.WARNING, msg, details)
        return CheckOutcome(self.name, S.HEALTHY, msg, details)


def _fmt_ms(ms) -> str:
    return f"{ms / 1000:.1f} s" if ms >= 1000 else f"{int(ms)} ms"
