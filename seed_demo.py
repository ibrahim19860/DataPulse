"""Creates sample pipeline outputs and a demo database with history.

    python seed_demo.py           # build demo data + monitor.db
    python seed_demo.py --reset   # wipe monitor.db first

It registers:
  * "Orders ETL" with all three stages (Extract -> Transform -> Load),
  * "Web Events Loader" and "Customer Dimension" as single-output pipelines,
runs three healthy days, then simulates a bad day so every check, the
stage view and notifications can be demonstrated.
"""
from __future__ import annotations

import csv
import os
import random
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

from monitor import Database, FlowMonitor, HealthCheckService, PipelineManager

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE, "sample_data")
random.seed(42)
NOW = datetime.now(timezone.utc).replace(microsecond=0)
ORDER_COLS = ["order_id", "customer_id", "order_date", "amount", "status"]


def make_orders(n, null_rate=0.0, dupes=0):
    rows = []
    for i in range(1, n + 1):
        rows.append([i, random.randint(1000, 1999),
                     (NOW - timedelta(minutes=random.randint(0, 600))).isoformat(),
                     round(random.uniform(5, 500), 2), random.choice(["paid", "shipped", "refunded"])])
        if random.random() < null_rate:
            rows[-1][1] = ""
    return rows + [list(r) for r in rows[:dupes]]


def write_csv(path, cols, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)


def write_table(db_path, table, cols, rows, types):
    conn = sqlite3.connect(db_path)
    conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.execute(f"CREATE TABLE {table} ({', '.join(f'{c} {t}' for c, t in zip(cols, types))})")
    conn.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(cols))})",
                     [[None if v == "" else v for v in r] for r in rows])
    conn.commit()
    conn.close()


def orders_day(paths, extract_rows, transform_rows, load_rows):
    raw, clean, wh = paths
    write_csv(raw, ORDER_COLS, extract_rows)
    write_csv(clean, ORDER_COLS, transform_rows)
    write_table(wh, "orders_fact", ORDER_COLS, load_rows, ["INTEGER", "INTEGER", "TEXT", "REAL", "TEXT"])


def write_customers(path, n, null_rate=0.0, extra_column=False):
    cols = ["customer_id", "name", "email", "signup_date", "country"] + (["loyalty_tier"] if extra_column else [])
    rows = []
    for i in range(1000, 1000 + n):
        email = "" if random.random() < null_rate else f"user{i}@example.com"
        row = [i, f"Customer {i}", email, (NOW - timedelta(days=random.randint(1, 900))).date().isoformat(),
               random.choice(["US", "CA", "MX", "IN", "GB"])]
        rows.append(row + ([random.choice(["bronze", "silver", "gold"])] if extra_column else []))
    write_csv(path, cols, rows)


def write_events(db_path, n, age_hours=0.5):
    latest = NOW - timedelta(hours=age_hours)
    rows = [(i, random.randint(1, 300), random.choice(["view", "click", "purchase"]),
             (latest - timedelta(minutes=random.randint(0, 120))).isoformat()) for i in range(n)]
    write_table(db_path, "web_events", ["event_id", "user_id", "event_type", "event_ts"], rows,
                ["INTEGER", "INTEGER", "TEXT", "TEXT"])


def main():
    os.makedirs(DATA, exist_ok=True)
    db_path = os.environ.get("DPHM_DB", os.path.join(BASE, "monitor.db"))
    if "--reset" in sys.argv and os.path.exists(db_path):
        os.remove(db_path)
    p = lambda name: os.path.join(DATA, name)  # noqa: E731
    order_paths = (p("raw_orders.csv"), p("clean_orders.csv"), p("warehouse.db"))

    db = Database(db_path)
    mgr, svc = PipelineManager(db), HealthCheckService(db)
    flows = FlowMonitor(db, svc)
    if db.list_pipelines():
        print(f"{db_path} already has pipelines; use --reset to rebuild.")
        return

    # --- initial data + registration ------------------------------------------
    first = make_orders(1000)
    orders_day(order_paths, first, first, first)
    write_customers(p("customers.csv"), 500, null_rate=0.01)
    write_events(p("warehouse.db"), 2000)

    ts = {"timestamp_column": "order_date", "duplicate_key_columns": ["order_id"]}
    ex = mgr.register("", "csv", "sample_data/raw_orders.csv", flow="Orders ETL", stage="extract",
                      description="Raw export of today's orders from the shop database.", thresholds=ts)
    tr = mgr.register("", "csv", "sample_data/clean_orders.csv", flow="Orders ETL", stage="transform",
                      description="Orders cleaned and joined to customers.", thresholds=ts)
    ld = mgr.register("", "sqlite", "sample_data/warehouse.db", table_name="orders_fact", flow="Orders ETL",
                      stage="load", description="Orders fact table in the warehouse.", thresholds=ts)
    cust = mgr.register("Customer Dimension", "csv", "sample_data/customers.csv",
                        description="Nightly customer dimension refresh.",
                        enabled_checks=["execution", "row_count", "missing_values", "duplicates", "schema"],
                        thresholds={"duplicate_key_columns": ["customer_id"], "missing_value_pct": 5})
    events = mgr.register("Web Events Loader", "sqlite", "sample_data/warehouse.db", table_name="web_events",
                          description="Hourly clickstream load into the warehouse.",
                          thresholds={"timestamp_column": "event_ts", "freshness_max_age_hours": 2,
                                      "row_count_variation_pct": 30})
    everything = (ex, tr, ld, cust, events)

    # --- three healthy days ----------------------------------------------------
    for n_orders, n_events in [(1000, 2000), (1040, 2150), (1010, 2080)]:
        rows = make_orders(n_orders)
        orders_day(order_paths, rows, rows, rows)
        write_events(p("warehouse.db"), n_events)
        for pl in everything:
            mgr.record_execution(pl.id, "success")
        flows.run("Orders ETL")
        svc.run(cust.id)
        svc.run(events.id)

    # --- bad day ---------------------------------------------------------------
    raw = make_orders(1020)                                   # Extract is fine
    clean = [list(r) for r in raw]
    for r in clean:                                           # bad customer join in Transform:
        if random.random() < 0.12:                            #   12% lose their customer_id
            r[1] = ""
    clean += [list(r) for r in clean[:25]]                    #   and 25 rows are duplicated
    loaded = clean[:610]                                      # Load stops part-way
    orders_day(order_paths, raw, clean, loaded)
    write_customers(p("customers.csv"), 505, null_rate=0.02, extra_column=True)   # schema Warning
    write_events(p("warehouse.db"), 2100, age_hours=5)                            # stale data
    for pl in (ex, tr, ld, cust):
        mgr.record_execution(pl.id, "success")
    mgr.record_execution(events.id, "failed", "Timeout connecting to clickstream API after 3 retries")
    flows.run("Orders ETL")
    svc.run(cust.id)
    svc.run(events.id)

    print(f"Demo ready in {db_path}:")
    f = flows.summary("Orders ETL")
    print(f"  {'Orders ETL':22s} {f['status']:8s} problems start at {f['first_problem']['stage']}")
    for st in f["stages"]:
        print(f"    {st['stage']:10s} {st['status']:8s} {len(st['issues'])} issue(s)")
    for pl in (cust, events):
        r = db.latest_result(pl.id)
        print(f"  {pl.name:22s} {r.status.value:8s} {len(r.issues)} issue(s)")
    print("Run:  python app.py   then open http://127.0.0.1:5000")


if __name__ == "__main__":
    main()
