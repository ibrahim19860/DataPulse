"""Infers a simple type per column so schema changes can be detected."""
from __future__ import annotations

from collections import Counter
from datetime import datetime

from ..models import PipelineOutput


def _value_type(v) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "integer"
    if isinstance(v, float):
        return "float"
    s = str(v).strip()
    if s.lower() in ("true", "false"):
        return "boolean"
    try:
        int(s)
        return "integer"
    except ValueError:
        pass
    try:
        float(s)
        return "float"
    except ValueError:
        pass
    if parse_datetime(s) is not None:
        return "datetime"
    return "string"


def parse_datetime(s):
    if s is None:
        return None
    if isinstance(s, datetime):
        return s
    s = str(s).strip()
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y", "%m/%d/%Y %H:%M", "%Y/%m/%d"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def infer_schema(output: PipelineOutput, sample: int = 1000) -> dict[str, str]:
    schema = {}
    for col in output.columns:
        types = Counter(_value_type(r[col]) for r in output.rows[:sample] if r.get(col) is not None)
        if not types:
            schema[col] = "unknown"
        elif set(types) <= {"integer", "float"}:
            schema[col] = "float" if "float" in types else "integer"
        else:
            schema[col] = types.most_common(1)[0][0]
    return schema
