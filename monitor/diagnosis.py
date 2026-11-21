"""Failure diagnosis: turns check results into an explanation of what went
wrong, where it started, the likely cause, the evidence and what to do.

It reasons across stages: for example, NULLs that appear in Transform but
not in the raw data point at the Transform step (a failed join), while a
row drop that starts in Extract points at the source, and Transform merely
passed it on. Each finding is a dict:

    {"stage", "severity", "title", "what", "cause", "evidence": [..], "fix"}
"""
from __future__ import annotations

import os
from collections import Counter
from datetime import datetime, timezone

from .database import Database
from .datasource import DataSourceError, PipelineDataSource, resolve_path
from .models import STAGES, HealthStatus as S

SEV = {"Critical": 2, "Warning": 1}
STAGE_ORDER = {s: i for i, s in enumerate(STAGES)}

# Generic explanations, used when no cross-stage rule applies (and for single pipelines).
GENERIC = {
    "execution": ("The last run failed.", "The job reported an error.",
                  "Read the error message, fix the failing step and re-run the job."),
    "row_count": ("The number of rows changed a lot.", "The source sent more or less data than usual, or a step dropped or multiplied rows.",
                  "Compare with the last healthy batch and check the step that produced this data."),
    "missing_values": ("Some columns have too many empty values.", "A field stopped being filled upstream, a join found no match, or parsing failed.",
                       "Look at the sample rows and check the step that fills these columns."),
    "duplicates": ("Some rows appear more than once.", "A join matched rows more than once, or data was loaded twice.",
                   "De-duplicate on the key columns and check joins for repeated keys."),
    "schema": ("The columns changed.", "The code or export that produces this data was changed.",
               "Change it back, or accept the new layout as the expected schema on the Settings page if it was intended."),
    "freshness": ("The data hasn't been updated recently.", "The job that writes it isn't running, or is stuck.",
                  "Check that the job is running and look at its latest logs."),
    "run_duration": ("The last run was much slower than usual.", "More data than usual, a slow source or lookup, or the machine was busy.",
                     "Check the job's logs for the slow step; compare row counts with the usual."),
    "data_source": ("The data couldn't be read.", "The file or table was moved, deleted, renamed or is locked.",
                    "Check that the file exists at the configured path."),
}

_cache: dict = {}


def _load(cfg):
    """Read a stage's data (cached by file modification time)."""
    path = resolve_path(cfg.source_path)
    try:
        key = (path, cfg.table_name, os.path.getmtime(path))
    except OSError:
        return None
    if key not in _cache:
        try:
            _cache.clear() if len(_cache) > 16 else None
            _cache[key] = PipelineDataSource.for_config(cfg).load()
        except DataSourceError:
            return None
    return _cache[key]


def _outcome(st, check):
    if not st or not st["latest"]:
        return None
    return next((o for o in st["latest"].outcomes if o.check == check), None)


def _bad(o):
    return o is not None and o.status in (S.WARNING, S.CRITICAL)


def _when(iso):
    try:
        t = datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return str(iso)
    mins = (datetime.now(timezone.utc) - (t if t.tzinfo else t.replace(tzinfo=timezone.utc))).total_seconds() / 60
    ago = "just now" if mins < 1 else f"{mins:.0f} min ago" if mins < 90 else f"{mins / 60:.1f} h ago"
    return f"{t.strftime('%H:%M')} UTC ({ago})"


def _null_pct(output, col):
    if not output or col not in output.columns or not output.rows:
        return None
    return round(sum(1 for r in output.rows if r.get(col) is None) / len(output.rows) * 100, 1)


def _dupes(output, cols):
    if not output or not output.rows:
        return 0
    cols = [c for c in cols if c in output.columns] or output.columns
    return sum(v - 1 for v in Counter(tuple(r.get(c) for c in cols) for r in output.rows).values() if v > 1)


def _f(stage, status, title, what, cause, evidence, fix, check):
    return {"stage": stage, "severity": status, "title": title, "what": what, "cause": cause,
            "evidence": [e for e in evidence if e], "fix": fix, "check": check}


# ---------------------------------------------------------------------------
def diagnose_flow(f: dict, db: Database) -> dict:
    """Explain a FlowMonitor.summary() result."""
    stages = {st["stage"]: st for st in f["stages"]}
    checked = [st for st in f["stages"] if st["latest"]]
    findings, explained = [], set()   # explained = (stage, check) pairs already covered

    def st_label(s):
        return s.capitalize()

    # --- 1. Nothing new is arriving -------------------------------------------
    stale = [st for st in checked if _bad(_outcome(st, "freshness"))]
    if checked and len(stale) == len(checked):
        worst = max(stale, key=lambda st: _outcome(st, "freshness").details.get("age_hours", 0))
        age = _outcome(worst, "freshness").details.get("age_hours", 0)
        findings.append(_f(
            f["stages"][0]["stage"], max((_outcome(st, "freshness").status.value for st in stale), key=SEV.get),
            "The ETL job seems to have stopped",
            f"No stage has produced new data for about {age * 60:.0f} minutes.",
            "Every stage went quiet at the same time, so the problem is the job itself: it crashed, was stopped, or its schedule isn't firing.",
            [f"{st_label(st['stage'])} last updated {_when(_outcome(st, 'freshness').details.get('latest'))}" for st in stale],
            "Check that the ETL job is running and read its latest log. In the demo, check that simulate_etl.py is still running.",
            "freshness"))
        explained |= {(st["stage"], "freshness") for st in stale}
    else:
        for st in stale:
            up = [u for u in checked if STAGE_ORDER[u["stage"]] < STAGE_ORDER[st["stage"]] and u not in stale]
            o = _outcome(st, "freshness")
            if up:
                findings.append(_f(
                    st["stage"], o.status.value, f"{st_label(st['stage'])} hasn't run since {_when(o.details.get('latest'))}",
                    f"{st_label(up[-1]['stage'])} has newer data, but {st['stage']} didn't produce a new batch.",
                    f"The {st['stage']} step failed or is stuck, so it's still holding an old batch.",
                    [o.message], f"Check the {st['stage']} step's logs and re-run it.", "freshness"))
                explained.add((st["stage"], "freshness"))

    # --- 2. A run reported failure ------------------------------------------------
    for st in checked:
        o = _outcome(st, "execution")
        if o and o.status == S.CRITICAL:
            ex = o.details.get("execution", {})
            findings.append(_f(
                st["stage"], "Critical", f"The {st['stage']} run failed",
                f"The job reported: {ex.get('message') or 'failed (no message given)'}.",
                "The step stopped with an error, so it didn't write a new batch. What you see for this stage is the previous run's data.",
                [f"Reported at {ex.get('reported_at', '')}"],
                f"Fix the error in the {st['stage']} code, then re-run the job.", "execution"))
            explained.add((st["stage"], "execution"))

    # --- 3. Row counts: source shortfall vs. rows lost inside Transform ----------
    def rc(stage):
        o = _outcome(stages.get(stage), "row_count")
        return o, (o.details if o else {})

    ex_o, ex_d = rc("extract")
    tr_o, tr_d = rc("transform")
    if _bad(ex_o):
        n, usual = ex_d.get("row_count"), ex_d.get("usual_row_count")
        fewer = usual and n < usual
        ev = [f"Extract has {n:,} rows; usually {usual:,}." if usual else ex_o.message]
        if tr_o and usual and tr_d.get("usual_row_count") and n:
            keep_now = tr_d["row_count"] / n * 100
            keep_usual = tr_d["usual_row_count"] / usual * 100
            if abs(keep_now - keep_usual) < 10:
                ev.append(f"Transform kept {keep_now:.0f}% of what it received, close to its usual {keep_usual:.0f}%, "
                          "so it just passed the shortfall on." if fewer else
                          f"Transform kept {keep_now:.0f}% of what it received, close to its usual {keep_usual:.0f}%.")
                explained.add(("transform", "row_count"))
        findings.append(_f(
            "extract", ex_o.status.value,
            "The source sent far fewer rows than usual" if fewer else "The source sent far more rows than usual",
            ex_o.message,
            "The problem is upstream of your ETL: the source system returned less data (an outage, a filter on the "
            "query, a pagination bug or a partial export)." if fewer else
            "The source returned extra data: a backfill, a duplicate export, or a changed query.",
            ev, "Check the source system and the extract query for this batch, then re-run the job.", "row_count"))
        explained.add(("extract", "row_count"))

    ex_rows = stages.get("extract", {}).get("latest").row_count if stages.get("extract") and stages["extract"]["latest"] else None
    if _bad(tr_o) and ("transform", "row_count") not in explained and ex_rows:
        n, usual_t = tr_d.get("row_count"), tr_d.get("usual_row_count")
        usual_e = ex_d.get("usual_row_count") or ex_rows
        keep_now, keep_usual = n / ex_rows * 100, (usual_t / usual_e * 100 if usual_t and usual_e else None)
        if keep_usual and keep_now < keep_usual:
            missing = int(round(ex_rows * (keep_usual - keep_now) / 100))
            findings.append(_f(
                "transform", tr_o.status.value, "Transform lost rows",
                f"Transform kept {keep_now:.0f}% of the {ex_rows:,} rows it received; it usually keeps {keep_usual:.0f}%. "
                f"About {missing:,} rows are missing.",
                "The input looks normal, so rows were lost inside the transformation: it stopped part-way "
                "(a crash or timeout), or a filter or inner join is dropping rows it shouldn't.",
                [f"Extract: {ex_rows:,} rows (normal)", f"Transform: {n:,} rows; usually {usual_t:,}"],
                "Check the transform logs for errors or timeouts, and review recent changes to its filters and joins.",
                "row_count"))
            explained.add(("transform", "row_count"))

    # --- 4. Duplicates: created by Transform, or arrived from the source? ------
    for st in checked:
        o = _outcome(st, "duplicates")
        if not _bad(o):
            continue
        d = o.details
        n = d.get("duplicate_rows", 0)
        examples = [", ".join(f"{k}={v}" for k, v in list(e.items())[:3]) for e in d.get("examples", [])[:3]]
        if st["stage"] != "extract" and stages.get("extract"):
            raw = _load(stages["extract"]["pipeline"])
            keys = st["pipeline"].thresholds.get("duplicate_key_columns") or (raw.columns if raw else [])
            raw_d = _dupes(raw, keys)
            if raw is not None and raw_d == 0:
                grew = ex_rows and st["latest"].row_count and st["latest"].row_count > ex_rows
                findings.append(_f(
                    st["stage"], o.status.value, f"{st_label(st['stage'])} created duplicate rows",
                    f"{n:,} rows ({d.get('duplicate_pct')}%) appear more than once after {st['stage']}, "
                    "but the raw data has no duplicates.",
                    "A join matched some rows more than once (the lookup table has repeated keys, a 'join fan-out'), "
                    "or the step ran twice and appended its output.",
                    [f"Raw data: 0 duplicates; {st['stage']}: {n:,}"]
                    + ([f"{st_label(st['stage'])} has {st['latest'].row_count - ex_rows:,} more rows than Extract"] if grew else [])
                    + [f"Example: {e}" for e in examples],
                    "Check the join keys in the lookup table for repeats, and make the step overwrite instead of append.",
                    "duplicates"))
                explained.add((st["stage"], "duplicates"))
                continue
        findings.append(_f(
            st["stage"], o.status.value, "Duplicate rows arrived from the source" if st["stage"] == "extract"
            else f"Duplicates in {st['stage']}", o.message,
            "The source sent repeated records." if st["stage"] == "extract" else GENERIC["duplicates"][1],
            [f"Example: {e}" for e in examples], GENERIC["duplicates"][2], "duplicates"))
        explained.add((st["stage"], "duplicates"))

    # --- 5. Missing values: blanked by Transform, or missing at the source? ----
    for st in checked:
        o = _outcome(st, "missing_values")
        if not _bad(o):
            continue
        bad_cols = o.details.get("violations", {})
        raw = _load(stages["extract"]["pipeline"]) if st["stage"] != "extract" and stages.get("extract") else None
        data = _load(st["pipeline"])
        for col, pct in sorted(bad_cols.items(), key=lambda x: -x[1])[:3]:
            raw_pct = _null_pct(raw, col)
            sample = []
            if data and data.rows:
                idcol = data.columns[0]
                sample = [str(r.get(idcol)) for r in data.rows if r.get(col) is None][:5]
            ev = [f"Sample rows with no {col}: {idcol} = {', '.join(sample)}" if sample else None]
            if raw_pct is not None and raw_pct < pct / 2:
                findings.append(_f(
                    st["stage"], o.status.value, f"{st_label(st['stage'])} emptied the '{col}' column",
                    f"{pct}% of rows have no {col} after {st['stage']}, but only {raw_pct}% were empty in the raw data.",
                    f"The values were lost inside {st['stage']}: a lookup or join found no match for these rows, "
                    f"so {col} came back empty. This often means IDs are missing from the reference table, or the join key changed.",
                    [f"Raw data: {raw_pct}% empty; after {st['stage']}: {pct}% empty"] + ev,
                    f"Check the join or lookup that fills {col}, and whether the reference table has these IDs.",
                    "missing_values"))
            else:
                findings.append(_f(
                    st["stage"], o.status.value,
                    f"'{col}' is missing in the source data" if st["stage"] == "extract" or raw_pct is not None
                    else f"'{col}' has too many empty values",
                    f"{pct}% of rows have no {col}." + (f" The raw data already had {raw_pct}% empty." if raw_pct is not None else ""),
                    "The values were already missing when the data arrived, so the source stopped filling this field."
                    if st["stage"] == "extract" or raw_pct is not None else GENERIC["missing_values"][1],
                    ev, "Ask the source owner why the field is empty, or add a default in the transform."
                    if st["stage"] == "extract" else GENERIC["missing_values"][2], "missing_values"))
        explained.add((st["stage"], "missing_values"))

    # --- 6. Schema changes, with rename detection -------------------------------
    for st in checked:
        o = _outcome(st, "schema")
        if not _bad(o):
            continue
        d = o.details
        removed, added, changed = d.get("removed", []), d.get("added", []), d.get("type_changes", {})
        exp, cur = d.get("expected", {}), d.get("current", {})
        renames = [(a, b) for a in removed for b in added if exp.get(a) == cur.get(b)] if len(removed) == len(added) == 1 else []
        where = "the source changed its export format" if st["stage"] == "extract" else f"the {st['stage']} code was changed"
        if renames:
            a, b = renames[0]
            title, what = f"Column '{a}' was renamed to '{b}'", f"{st_label(st['stage'])} no longer has '{a}'; it has a new column '{b}' of the same type ({exp.get(a)})."
        elif removed:
            title, what = f"{st_label(st['stage'])} is missing column{'s' if len(removed) > 1 else ''} {', '.join(removed)}", o.message
        elif changed:
            title, what = f"A column changed type in {st['stage']}", o.message
        else:
            title, what = f"{st_label(st['stage'])} has new column{'s' if len(added) > 1 else ''}", o.message
        findings.append(_f(
            st["stage"], o.status.value, title, what,
            f"The layout changed because {where}. Anything downstream that expects the old columns will break.",
            [f"Expected: {', '.join(exp)}", f"Now: {', '.join(cur)}"],
            "Change it back, or, if the change is intended, open this stage's Settings and click "
            "'Use the current output as the expected schema'.", "schema"))
        explained.add((st["stage"], "schema"))

    # --- 7. Slow runs ---------------------------------------------------------------
    for st in checked:
        o = _outcome(st, "run_duration")
        if not _bad(o):
            continue
        rows_ok = not _bad(_outcome(st, "row_count"))
        findings.append(_f(
            st["stage"], o.status.value, f"{st_label(st['stage'])} ran {o.details.get('times_usual')}x slower than usual",
            o.message,
            "The row count is normal, so it isn't extra data: a slow lookup or source, a missing index, or a busy machine."
            if rows_ok else "It also processed an unusual number of rows, which may explain the time.",
            [f"Row count: {st['latest'].row_count:,} ({'normal' if rows_ok else 'unusual'})"],
            "Check the step's logs for which part was slow and whether the machine was busy.", "run_duration"))
        explained.add((st["stage"], "run_duration"))

    # --- 8. Rows lost or multiplied between stages (not already explained) -----
    for h in f["handoffs"]:
        if not h or h["status"] == S.HEALTHY:
            continue
        if h["to"] == "load":
            findings.append(_f(
                "load", h["status"].value, f"Load wrote only {h['to_rows']:,} of {h['from_rows']:,} rows"
                if h["to_rows"] < h["from_rows"] else "Load wrote more rows than Transform produced",
                h["message"], "The load step stopped part-way (a timeout, constraint violation or full disk), or it loaded twice.",
                [f"Transform: {h['from_rows']:,} rows → Load: {h['to_rows']:,} rows"],
                "Check the load logs for errors, then reload this batch.", "handoff"))
        elif not any(x["stage"] == h["to"] and x["check"] in ("duplicates", "row_count") for x in findings):
            findings.append(_f(h["to"], h["status"].value, f"Rows don't add up between {h['from']} and {h['to']}",
                               h["message"], "A join is multiplying rows, or a filter is removing far more than usual.",
                               [f"{h['from'].capitalize()}: {h['from_rows']:,} → {h['to'].capitalize()}: {h['to_rows']:,}"],
                               "Review the joins and filters in the transform step.", "handoff"))

    # --- 9. Anything left: generic explanation ---------------------------------
    for st in checked:
        for o in st["issues"]:
            if (st["stage"], o.check) in explained:
                continue
            what, cause, fix = GENERIC.get(o.check, (o.message, "", ""))
            findings.append(_f(st["stage"], o.status.value, f"{st_label(st['stage'])}: {what[:-1].lower() if what.endswith('.') else what}",
                               o.message, cause, [], fix, o.check))

    findings.sort(key=lambda x: (STAGE_ORDER.get(x["stage"], 9), -SEV.get(x["severity"], 0)))
    first = findings[0] if findings else None
    since = _broken_since(db, stages.get(first["stage"])) if first else None
    if not findings:
        headline = "Everything looks normal." if checked else "Not checked yet."
    else:
        headline = first["title"] + (f", plus {len(findings) - 1} more problem{'s' if len(findings) > 2 else ''}"
                                     if len(findings) > 1 else "")
    return {"status": f["status"], "headline": headline, "findings": findings,
            "root_stage": first["stage"] if first else None, **(since or {})}


def _broken_since(db: Database, st):
    """When did the first failing stage last look healthy?"""
    if not st:
        return None
    hist = db.list_results(st["pipeline"].id, 200)   # newest first
    first_bad = None
    for r in hist:
        if r.status in (S.WARNING, S.CRITICAL):
            first_bad = r
        else:
            return {"broken_since": first_bad.checked_at if first_bad else None, "last_healthy": r.checked_at}
    return {"broken_since": first_bad.checked_at if first_bad else None, "last_healthy": None}


def diagnose_pipeline(cfg, latest, db: Database) -> dict:
    """Single (non-staged) pipeline: per-check explanations."""
    if not latest:
        return {"status": "Not checked", "headline": "Not checked yet.", "findings": []}
    findings = []
    for o in sorted(latest.issues, key=lambda o: -SEV.get(o.status.value, 0)):
        what, cause, fix = GENERIC.get(o.check, (o.message, "", ""))
        findings.append(_f("", o.status.value, what[:-1] if what.endswith(".") else what, o.message, cause, [], fix, o.check))
    st = {"pipeline": cfg}
    since = _broken_since(db, st) if findings else {}
    return {"status": latest.status.value, "headline": findings[0]["title"] if findings else "Everything looks normal.",
            "findings": findings, **since}
