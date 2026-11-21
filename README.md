# Data Pipeline Health Monitor (v2: automated)

CS-5213-001 Fall 2026: Anushka Reddy Annareddy, Srija Reddy Koya, Ibrahim Mohammed

A web-based system that watches the files an ETL job produces. Every few
seconds a scheduler (APScheduler) reads the CSVs from **before** and **after**
transformation, runs the health checks (row count, missing values,
duplicates, schema, freshness), stores the results in SQLite, and the Flask
dashboard updates live. When a pipeline turns Warning or Critical, it
sends an email (Mailtrap) that explains what went wrong. Pages have trend
charts and a diagnosis, and you can download PDF/CSV reports.

```
 ETL job / simulate_etl.py
        │ writes
        ▼
 etl_data/raw/orders.csv          (before transformation  → Extract stage)
 etl_data/transformed/orders.csv  (after transformation   → Transform stage)
        │ every 15 s (APScheduler)
        ▼
 FolderWatcher ──► QualityCheckEngine (Strategy checks) ──► SQLite
        │                                                    │
        └──► AlertService ──► EmailNotifier (Mailtrap API)  ▼
                                              Flask dashboard (polls /api/live, redraws)
```

## Quick start

```bash
pip install -r requirements.txt

# terminal 1: the monitor (dashboard + scheduler)
python app.py                      # open http://127.0.0.1:5000

# terminal 2: a fake ETL job that writes new batches every 20 s
python simulate_etl.py
```

Within one scan the dashboard shows `orders` and `customers`, each with an
Extract → Transform chain. The sidebar shows **Live**, the scan interval and
the time of the last scan. Pages redraw by themselves when new results arrive.

Use your own ETL instead of the simulator: write the before-transformation
CSV to `etl_data/raw/<name>.csv` and the after-transformation CSV with the
**same name** to `etl_data/transformed/<name>.csv`. New files are picked up
automatically.

### Automatic or Manual upload

A switch on the dashboard, the Upload page and the Automation page picks how
data gets in:

* **Automatic**: APScheduler scans `etl_data/` every 15 s (the default).
* **Manual upload**: the scheduler is off. Open **Upload CSV**, choose the
  before-transformation file, the after-transformation file, or both, give the
  pipeline a name, and click **Upload and check**. The files are saved into
  `etl_data/raw/` and `etl_data/transformed/` under that name and checked
  immediately. Upload again with the same name to check the next batch;
  row counts are compared with earlier uploads.

Uploads also work in Automatic mode. The mode is remembered across restarts.

### The simulator

```bash
python simulate_etl.py --every 20 --fault-rate 0.3     # defaults
python simulate_etl.py --once --fault lost_rows        # one batch with a chosen fault
python simulate_etl.py --clean                         # start from empty folders
```

The first 2 batches are always clean, so the monitor learns a good baseline.
After that, each dataset has a `--fault-rate` chance per batch of one fault:

| Fault | What happens | Caught by |
|---|---|---|
| `nulls` | bad join: 15% of transformed rows lose their key | Missing Values (Transform) |
| `duplicates` | join fan-out: ~10% of rows duplicated | Duplicates; Transform has more rows than Extract |
| `lost_rows` | Transform crashed half-way | Row Count (Transform); rows between stages |
| `schema` | Transform renamed a column | Schema (Transform) |
| `raw_drop` | the source sent ~60% fewer rows | Row Count (Extract), so problems start at Extract |
| `stale` | the job skipped a run | Data Freshness, after the stale limit |
| `slow` | Transform took ~4x longer | Run Duration |
| `job_failed` | Transform crashed; no new transformed file | Execution Status (Transform) |

Keep `--every` longer than the scan interval, or some batches are replaced
before the monitor sees them.

### Email alerts (Mailtrap, free)

1. Sign up at https://mailtrap.io and open **Email API/SMTP**. The free plan sends up to 150 emails a day.
2. Create an **API token for sending** and copy it (shown after `Bearer` in the code sample).
3. Copy `.env.example` to `.env` and set `MAILTRAP_API_TOKEN`. Leave `EMAIL_FROM=hello@demomailtrap.co` to use the demo sender.
4. Restart `python app.py`, open **Automation**, tick "Send an email…", add your Mailtrap account's email address as the recipient, click **Send a test email**.

**Demo sender limits:** `hello@demomailtrap.co` only delivers to the email address
of the Mailtrap account owner, and only a small number of emails in total. To
alert teammates, add and verify your own domain under **Sending Domains** and set
`EMAIL_FROM` to an address on it.

Alert emails include the diagnosis (what happened, likely cause, evidence,
what to do) and a link to the result. An email goes out when a pipeline
*enters* Warning/Critical or its problems change, not on every scan. At most
`email_max_per_hour` (default 20) are sent; extra alerts still appear under
Notifications. The token stays in `.env` (git-ignored) and is never stored in
the database or shown in the page.

### Failure diagnosis ("What went wrong")

Every pipeline page, the home page and each alert email explain the problem,
not just the status. For each finding the monitor states **what happened**,
the **likely cause**, the **evidence** and **what to do**. It reasons across
stages by reading both files:

| Situation | Diagnosis |
|---|---|
| Column empty after Transform but filled in the raw data | "Transform emptied the 'customer_id' column": a join or lookup found no match. Shows sample row IDs. |
| Duplicates after Transform, none in raw | "Transform created duplicate rows": join fan-out. Shows example keys. |
| Transform keeps far fewer rows than its usual share | "Transform lost rows": crash, timeout or over-filtering. Estimates how many. |
| Extract itself is down and Transform keeps its usual share | "The source sent far fewer rows than usual": the problem is upstream; Transform just passed it on. |
| One column disappeared and a new one of the same type appeared | "Column 'amount' was renamed to 'total'" |
| Every stage stopped updating together | "The ETL job seems to have stopped" |
| A stage run reported failure / took much longer | "The transform run failed: <error>" / "Transform ran 4.6x slower than usual" |

It also shows when the problem started and when the stage was last healthy,
and marks the finding to **start here** (the earliest stage that broke).

### Charts

Each pipeline page has a **Trends** section built from the stored history:

| Chart | Shows |
|---|---|
| Pipeline health over time | one square per check per stage, coloured by result |
| Rows at each stage | Extract vs Transform vs Load row counts |
| Missing values / Duplicate rows | the emptiest column's % and the duplicate % per stage |
| Check results by stage | Healthy / Warning / Critical counts |
| Stage run time | how long each run took (from `runs.log` or the API); ✕ marks failed runs |

The home page adds a health-over-time strip for every pipeline. A table view
of the chart data is available under each set of charts. Charts use Chart.js
4.4.4, bundled in `static/vendor/`, so it works offline.

### Downloadable reports

* **Report** (PDF) on the home page covers every pipeline; **PDF report** on a
  pipeline page covers that one. It has a summary page, then per pipeline: the
  diagnosis, the current stages, a row-count chart and recent checks.
* **CSV** downloads the check history (pipeline, stage, time, status, rows,
  problems) for opening in Excel.
* URLs: `/report.pdf`, `/report.csv`, with `?flow=<name>` or `?pid=<id>` for one pipeline.

### Stage run reports (durations and failures)

The ETL job can report each stage run, which feeds the *Execution Status*
and *Run Duration* checks and the run-time chart. Either append a line to
`etl_data/runs.log`:

```json
{"pipeline": "orders", "stage": "transform", "status": "success", "duration_ms": 2300, "message": ""}
```

or call `POST /api/flows/orders/runs` with the same fields. The simulator
does the former (its durations are simulated).

### Settings (Automation page)

| Setting | Default | Meaning |
|---|---|---|
| Watch folder | `etl_data` | contains `raw/` and `transformed/` |
| Scan every | 15 s | APScheduler interval; changes apply immediately |
| Stale after | 10 min | file not updated for this long → Warning (2× → Critical) |
| Re-check unchanged files | 300 s | changed files are always checked on the next scan |
| Automatic / Manual upload | Automatic | Manual upload turns the scheduler off |
| Scan now | | one scan straight away, in either mode |

Environment variables: `MAILTRAP_API_TOKEN`, `EMAIL_FROM`, `EMAIL_FROM_NAME`, `PUBLIC_URL`
(link inside emails), `DPHM_DB` (database file), `PORT`, `FLASK_DEBUG`.

### Older demo data

`python seed_demo.py --reset` still builds the v1 demo (Orders ETL with a
Load stage, plus two hand-registered pipelines). You can also add any CSV or
SQLite table by hand on **Add pipeline**.

## ETL stages

A pipeline can be monitored as a whole (one output) or stage by stage. To
monitor stages, add each stage's file or table with the same **Pipeline it
belongs to** name and a **Stage** of Extract, Transform or Load. The site then:

* shows the stages as Extract → Transform → Load, each with its own checks and history;
* names the **first stage with problems**, so you know where to look;
* compares row counts between neighbouring stages:

| Step | Healthy | Warning | Critical |
|---|---|---|---|
| Extract → Transform | same or fewer rows (filtering) | more rows (join creating duplicates), or over 50% dropped | – |
| Transform → Load | exactly the same rows | rows differ by up to 10% | rows differ by more than 10% |

Stages are optional. A pipeline added without a stage works exactly as before.

## Architecture (P2 §2)

Three tiers, as in the P2 design:

```
Presentation   templates/ + static/        Web dashboard (Jinja2 + CSS)
Application    app.py                      BackendAPI (HTML routes + /api JSON)
               monitor/services.py         PipelineManager, HealthCheckService,
                                           QualityCheckEngine, AlertService
               monitor/checks/             HealthCheck strategies
               monitor/datasource.py       PipelineDataSource (CSV, SQLite)
Data           monitor/database.py         Database (SQLite)
```

### Class diagram → code

| P2 class | Code |
|---|---|
| MonitoringDashboard | `templates/*.html`, HTML routes in `app.py` |
| BackendAPI | `/api/...` routes in `app.py` |
| PipelineManager | `monitor/services.py` |
| HealthCheckService | `monitor/services.py` |
| *(added)* FlowMonitor | `monitor/services.py`: groups E/T/L stages and compares rows between them |
| *(added)* FolderWatcher | `monitor/watcher.py`: APScheduler job that finds raw/transformed CSVs and checks changed files |
| *(added)* EmailNotifier | `monitor/notify.py`: Mailtrap Email API alerts with an hourly cap (P2 §3.3) |
| *(added)* Diagnosis | `monitor/diagnosis.py`: explains failures across stages |
| *(added)* Reports | `monitor/report.py`: PDF (reportlab) and CSV exports |
| *(added)* RunDurationCheck | `monitor/checks/builtin.py`: another Strategy, flags slow runs |
| *(added)* Settings | `monitor/settings.py`: scan interval, folder, email options stored in SQLite |
| QualityCheckEngine | `monitor/services.py` |
| AlertService | `monitor/services.py` |
| Database | `monitor/database.py` |
| PipelineDataSource | `monitor/datasource.py` (`CSVDataSource`, `SQLiteTableDataSource`) |
| PipelineConfiguration, PipelineOutput, HealthCheckResult | `monitor/models.py` |
| HealthCheck (interface) | `monitor/checks/base.py` |
| RowCountCheck, NullValueCheck, DuplicateCheck, SchemaCheck | `monitor/checks/builtin.py` |
| *(added)* ExecutionStatusCheck, FreshnessCheck | `monitor/checks/builtin.py` — the "freshness check" P2 §3.2 says can be added later |

### Strategy pattern (P2 §3.2)

`QualityCheckEngine` runs each check a pipeline has enabled through the common
`HealthCheck.execute(output, config, ctx)` interface. It doesn't know how any one
check works. To add a check, write a new class; no existing code changes:

```python
from monitor.checks import HealthCheck, register
from monitor.models import CheckOutcome, HealthStatus

@register
class NegativeAmountCheck(HealthCheck):
    name, label = "negative_amount", "Negative Amounts"

    def execute(self, output, config, ctx):
        bad = sum(1 for r in output.rows if r.get("amount") and float(r["amount"]) < 0)
        status = HealthStatus.WARNING if bad else HealthStatus.HEALTHY
        return CheckOutcome(self.name, status, f"{bad} negative amounts.")
```

Import the module (e.g. from `monitor/checks/__init__.py`). The check then
appears automatically in the register and configure forms.

## How status is decided

Each check returns Healthy, Warning, Critical or Skipped (not applicable, e.g.
no previous run to compare). The pipeline's overall status is the **worst**
non-skipped result (FR8). Numeric checks warn above the threshold and go
Critical above 2× the threshold. If the data source can't be read, the result
is Critical with "checks could not be completed" (P2 §3.4).

| Check | Warning | Critical |
|---|---|---|
| Execution | last run still `running` | last run `failed` |
| Row count | change vs. the usual count (median of the last 5 checks) > limit % | > 2× limit, or below minimum rows |
| Missing values | any column NULL % > limit | > 2× limit |
| Duplicates | duplicate % > limit | > max(2× limit, 10%) |
| Schema | new column added | column removed or type changed |
| Freshness | age > max hours | > 2× max hours |
| Run duration | last run > slow-run factor × usual (default 2×) | > 2× the factor |

Values `""`, `NULL`, `None`, `NA`, `N/A`, `NaN`, `nil` count as missing.

Notifications (FR12) are created only when a pipeline *enters* Warning/Critical
or its set of issues changes. That way a pipeline that stays broken doesn't create a
notification on every check.

## Requirements traceability (P1 §II)

| Req | Where | Test |
|---|---|---|
| FR1 Pipeline Registration | `PipelineManager.register`, `/pipelines/new`, `POST /api/pipelines` | `test_register_*` |
| FR2 Execution Monitoring | `ExecutionStatusCheck`, `POST /api/pipelines/<id>/executions` | `test_execution_failed_is_critical` |
| FR3 Row Count | `RowCountCheck` | `test_row_count*` |
| FR4 Missing Values | `NullValueCheck` | `test_missing_values`, `test_csv_null_tokens_are_detected` |
| FR5 Duplicates | `DuplicateCheck` | `test_duplicates_full_row_and_key` |
| FR6 Schema | `SchemaCheck` + baseline in `PipelineConfiguration.expected_schema` | `test_schema_changes` |
| FR7 Freshness | `FreshnessCheck` | `test_freshness_by_column` |
| FR8 Health Status | `HealthStatus.worst`, `HealthCheckService.run` | `test_overall_status_is_worst`, `test_unavailable_source_reports_critical` |
| FR9 Dashboard | `/` and `/pipelines/<id>` | `test_web_and_api_flow` |
| FR10 History | `health_results` table, history panel | `test_history_persists_across_restart` |
| FR11 Thresholds | `PipelineManager.configure`, `/pipelines/<id>/configure` | `test_configure_thresholds_and_checks` |
| FR12 Notification | `AlertService`, `/notifications` | `test_notification_on_problem_not_repeated` |
| ETL stage monitoring (extension) | `FlowMonitor`, `/flows/<name>` | `test_flow_*`, `test_stage_registration_rules`, `test_old_database_is_upgraded` |
| Automated scanning (v2) | `FolderWatcher` + APScheduler | `test_watcher_*`, `test_scheduler_start_pause_resume` |
| Email alerts (v2) | `EmailNotifier` (Mailtrap) | `test_mailtrap_*`, `test_email_*` |
| Failure diagnosis (v2) | `monitor/diagnosis.py` | `test_diagnosis_*` (one per simulated fault) |
| Charts + reports (v2) | `monitor/charts.py`, `monitor/report.py` | `test_charts_and_reports` |
| Stage run tracking (v2) | `runs.log`, `/api/flows/<name>/runs`, `RunDurationCheck` | `test_runs_log_*`, `test_stage_run_api` |
| Live dashboard (v2) | `/api/live` + polling script in `base.html` | `test_live_api_and_automation_pages` |
| CSV upload + mode switch (v2) | `/upload`, `/mode`, `FolderWatcher.set_mode` | `test_upload_*`, `test_mode_switch` |
| NFR1 Performance (<3 s) | page timings asserted | `test_web_and_api_flow` |
| NFR2 Reliability | SQLite persistence | `test_history_persists_across_restart` |
| NFR3 Usability | consistent status badges/colours on every page | manual |
| NFR4 Maintainability | Strategy pattern + check registry | `test_new_check_can_be_added` |

Use cases: UC1 `/pipelines/new` · UC2 `/pipelines/<id>/configure` ·
UC3 *Run health check* button · UC4 `/` · UC5 `/pipelines/<id>`, `/results/<id>` ·
UC6 history panel on `/pipelines/<id>` · UC7 `/notifications` → opens the result.

## REST API

| Method | Path | Body / notes |
|---|---|---|
| GET | `/api/checks` | available checks |
| GET | `/api/pipelines` | all pipelines with current status |
| POST | `/api/pipelines` | `{name, source_type: "csv"\|"sqlite", source_path, table_name?, description?, enabled_checks?, thresholds?, flow?, stage?: "extract"\|"transform"\|"load"}` |
| GET | `/api/pipelines/<id>` | config + latest result |
| PUT | `/api/pipelines/<id>/config` | `{enabled_checks?, thresholds?, description?, source_path?, table_name?}` |
| DELETE | `/api/pipelines/<id>` | |
| POST | `/api/pipelines/<id>/check` | runs a health check, returns result |
| GET | `/api/pipelines/<id>/history?limit=50` | past results |
| POST | `/api/pipelines/<id>/executions` | `{status: "success"\|"failed"\|"running", message?, run_check?: true}` |
| GET | `/api/flows` | every staged pipeline with stage statuses and row handoffs |
| GET | `/api/flows/<name>` | one staged pipeline |
| POST | `/api/flows/<name>/check` | checks every stage in order |
| POST | `/upload` | multipart form: `name?`, `raw?` (CSV), `transformed?` (CSV) |
| POST | `/mode` | form field `mode=automatic` or `mode=upload` |
| GET | `/api/flows/<name>/charts?n=60` | data behind the trend charts |
| POST | `/api/flows/<name>/runs` | `{stage, status, duration_ms?, message?}` |
| GET | `/report.pdf`, `/report.csv` | `?flow=<name>` or `?pid=<id>` for one pipeline |
| GET | `/api/live` | change marker, unread count and scheduler state (polled by the pages) |
| GET | `/api/notifications?unread=1` | |
| POST | `/api/notifications/<id>/read` | |

Example: a pipeline reports its own run and triggers a check:

```bash
curl -X POST http://127.0.0.1:5000/api/pipelines/1/executions \
     -H "Content-Type: application/json" \
     -d '{"status": "success", "run_check": true}'
```

## Scope notes (P1 §II.C, §II.E)

The monitor reads pipeline outputs. It doesn't create, run or repair the ETL
pipelines themselves. Its scheduler only schedules the *checks*. The ETL job
(or `simulate_etl.py`) is a separate program. Supported sources are CSV files
and SQLite tables; other databases can be added by subclassing
`PipelineDataSource`. Notifications appear in the dashboard and, when email is
set up, by email (P2 §3.3).

Known limits: each check reads the whole file into memory, so files of
millions of rows will be slow. The watcher pairs files only by identical names
in `raw/` and `transformed/`. The development server is for local use; don't
expose it to the internet.
