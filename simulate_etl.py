"""Fake ETL job for demos. Every few seconds it writes a new batch of
before-transformation data to <dir>/raw/ and after-transformation data to
<dir>/transformed/, and sometimes injects a realistic fault.

    python simulate_etl.py                  # new batch every 20 s, 30% fault chance
    python simulate_etl.py --every 10 --fault-rate 0.5
    python simulate_etl.py --once --fault lost_rows    # one batch with a chosen fault
    python simulate_etl.py --clean          # delete old files first

Faults (picked at random, one per dataset per round):
    nulls        bad join in Transform: 15% of rows lose their key
    duplicates   join fan-out in Transform: ~10% of rows duplicated
    lost_rows    Transform crashed half-way: only ~50% of rows written
    schema       Transform renamed a column
    raw_drop     the source sent ~60% fewer rows than usual
    stale        the job skipped this run (files not updated)
    slow         Transform took ~4x longer than usual
    job_failed   Transform crashed: the run is reported as failed and no new transformed file is written

Each stage run is also appended to <dir>/runs.log (status + how long it took),
which the monitor reads to chart stage durations and catch failed runs.
Durations are simulated, since this fake job finishes in milliseconds.
Run it next to `python app.py` and watch the dashboard react.
"""
from __future__ import annotations

import argparse
import csv
import os
import random
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
FAULTS = ["nulls", "duplicates", "lost_rows", "schema", "raw_drop", "stale", "slow", "job_failed"]
import json  # noqa: E402


def now():
    return datetime.now(timezone.utc).replace(microsecond=0)


# --------------------------------------------------------------- datasets
def orders_raw(n):
    t = now()
    return ["order_id", "customer_id", "order_ts", "amount", "status"], [
        [i, random.randint(1000, 1999), (t - timedelta(seconds=random.randint(0, 3600))).isoformat(),
         f"{random.uniform(5, 500):.2f}", random.choice(["paid", "paid", "shipped", "cancelled"])]
        for i in range(1, n + 1)]


def orders_transform(cols, rows):
    """Drop cancelled orders, round amounts, add order_day."""
    out = [[r[0], r[1], r[2], round(float(r[3]), 1), r[4], r[2][:10]] for r in rows if r[4] != "cancelled"]
    return cols + ["order_day"], out


def customers_raw(n):
    return ["customer_id", "name", "email", "country", "signup_date"], [
        [i, f"Customer {i}", f"user{i}@example.com", random.choice(["US", "CA", "MX", "IN", "GB"]),
         (now() - timedelta(days=random.randint(1, 900))).date().isoformat()]
        for i in range(1000, 1000 + n)]


def customers_transform(cols, rows):
    """Lower-case emails and add email_domain."""
    return cols + ["email_domain"], [r[:2] + [r[2].lower()] + r[3:] + [r[2].split("@")[1]] for r in rows]


DATASETS = {
    "orders": (orders_raw, orders_transform, 800, 1, "amount"),        # key column 1, rename target
    "customers": (customers_raw, customers_transform, 400, 0, "country"),
}


# ------------------------------------------------------------------- faults
def apply_fault(fault, key_idx, rename_col, raw, transformed):
    (rc, rr), (tc, tr) = raw, transformed
    if fault == "nulls":
        for r in random.sample(tr, k=max(1, len(tr) * 15 // 100)):
            r[key_idx] = ""
    elif fault == "duplicates":
        tr = tr + [list(r) for r in random.sample(tr, k=max(1, len(tr) // 10))]
    elif fault == "lost_rows":
        tr = tr[: len(tr) // 2]
    elif fault == "schema":
        tc = [("total" if c == rename_col and rename_col == "amount" else
               "country_code" if c == rename_col else c) for c in tc]
    return (rc, rr), (tc, tr)


def write_atomic(path, cols, rows):
    """Write to a temp file then rename, so the monitor never reads half a file."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-", suffix=".csv")
    with os.fdopen(fd, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)
    os.replace(tmp, path)


def log_run(root, pipeline, stage, status, duration_ms, message=""):
    os.makedirs(root, exist_ok=True)
    with open(os.path.join(root, "runs.log"), "a", encoding="utf-8") as f:
        f.write(json.dumps({"pipeline": pipeline, "stage": stage, "status": status, "duration_ms": duration_ms,
                            "message": message, "finished_at": now().isoformat()}) + "\n")


def run_round(root, fault_rate, forced=None, n=0, warmup=0):
    stamp = now().strftime("%H:%M:%S")
    for name, (make_raw, transform, size, key_idx, rename_col) in DATASETS.items():
        clean = n <= warmup and not forced      # first batches are clean so the monitor learns a good baseline
        fault = forced or (None if clean else (random.choice(FAULTS) if random.random() < fault_rate else None))
        if fault == "stale":
            print(f"[{stamp}] round {n:>3}  {name:10s} skipped (stale)")
            continue
        rows = int(size * random.uniform(0.92, 1.08))
        if fault == "raw_drop":
            rows = int(rows * 0.4)
        raw = make_raw(rows)
        tr = transform(*raw)
        raw, tr = apply_fault(fault, key_idx, rename_col, raw, (tr[0], [list(r) for r in tr[1]]))
        extract_ms = int(len(raw[1]) * random.uniform(1.6, 2.2))            # simulated: ~2 ms per row
        write_atomic(os.path.join(root, "raw", f"{name}.csv"), *raw)
        log_run(root, name, "extract", "success", extract_ms)
        transform_ms = int(len(raw[1]) * random.uniform(2.6, 3.4) * (4 if fault == "slow" else 1))
        if fault == "job_failed":
            log_run(root, name, "transform", "failed", int(transform_ms * 0.4),
                    f"KeyError: '{rename_col}' while joining {name} to the lookup table")
            print(f"[{stamp}] round {n:>3}  {name:10s} raw {len(raw[1]):>4} rows → transform FAILED   FAULT: job_failed")
            continue
        write_atomic(os.path.join(root, "transformed", f"{name}.csv"), *tr)
        log_run(root, name, "transform", "success", transform_ms)
        print(f"[{stamp}] round {n:>3}  {name:10s} raw {len(raw[1]):>4} rows → transformed {len(tr[1]):>4} rows"
              + (f"   FAULT: {fault}" if fault else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default=os.path.join(BASE, "etl_data"), help="folder with raw/ and transformed/")
    ap.add_argument("--every", type=float, default=20,
                    help="seconds between batches (default 20; keep it longer than the monitor's scan interval)")
    ap.add_argument("--fault-rate", type=float, default=0.3, help="chance of a fault per dataset (0-1)")
    ap.add_argument("--fault", choices=FAULTS, help="force this fault in every batch")
    ap.add_argument("--once", action="store_true", help="write one batch and exit")
    ap.add_argument("--clean", action="store_true", help="delete raw/ and transformed/ first")
    ap.add_argument("--warmup", type=int, default=2, help="number of fault-free batches at the start (default 2)")
    ap.add_argument("--seed", type=int)
    a = ap.parse_args()
    if a.seed is not None:
        random.seed(a.seed)
    if a.clean:
        for sub in ("raw", "transformed"):
            shutil.rmtree(os.path.join(a.dir, sub), ignore_errors=True)
        if os.path.exists(os.path.join(a.dir, "runs.log")):
            os.remove(os.path.join(a.dir, "runs.log"))
    print(f"Writing batches to {a.dir}/raw and {a.dir}/transformed"
          + ("" if a.once else f" every {a.every:g}s. Press Ctrl+C to stop."))
    n = 1
    try:
        while True:
            run_round(a.dir, a.fault_rate, a.fault, n, a.warmup)
            if a.once:
                break
            n += 1
            time.sleep(a.every)
    except KeyboardInterrupt:
        print("\nStopped.")
        sys.exit(0)


if __name__ == "__main__":
    main()
