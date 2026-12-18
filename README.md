# GridWatch

Hourly US electricity demand, forecasts and generation since 2024, joined with weather, in one warehouse that keeps
itself right when past figures are revised.

The US Energy Information Administration (EIA) republishes its hourly grid files every day and changes figures it has
already published. GridWatch reloads the files that could still change, updates only the rows that differ, keeps what
they said before, and rebuilds only the affected hours.

```
EIA-930 files (about 260,000 rows per half-year) ─┐
                                                  ├─> raw.* ─> staging.* ─> marts.*       Airflow: daily, and monthly for old files
NOAA GHCNh, 22 city weather stations ─────────────┘  loader     dbt views    dbt tables
```

| Table | One row per | What |
|---|---|---|
| `raw.balance`, `raw.balance_history` | operator and hour | latest figures, and every earlier version with its dates |
| `marts.fct_grid_hourly` | operator and hour | demand, the operator's own day-ahead forecast, generation by fuel, weather (incremental) |
| `marts.mart_forecast_accuracy_monthly` | operator and month | error and bias of that forecast |
| `marts.mart_fuel_mix_daily` | operator and day | energy by source, renewable share |
| `marts.mart_revisions` | changed figure | before, after, and how long after the hour it changed |

Now: 1.57 million grid rows for 64 operators, 566,000 hourly weather readings, 506 MB. History of revisions starts with
the first load (December 17, 2026), because EIA doesn't publish earlier versions, so `mart_revisions` starts out empty.

## Architecture

```mermaid
flowchart LR
  EIA["EIA-930 hourly grid files"] -->|ETag check, changed files only| L[pipeline.load]
  NOAA["NOAA GHCNh, 22 weather stations"] --> L
  L -->|upsert, keep old versions| RAW[("raw.*<br>Postgres 17")]
  RAW --> STG["staging.*<br>dbt views"] --> MARTS["marts.*<br>dbt tables, incremental"]
  MARTS --> FR[fct_demand_first_reported]
  MARTS --> AL[mart_data_alerts]
  MARTS --> PAGE["pipeline.report<br>summary page"]
  MARTS --> LC["LoadCast (ML2)"]
  AF["Airflow DAG<br>off by default"] -.runs.-> L & STG & PAGE
```

![GridWatch summary page](docs/summary.png)

## How it handles trouble

- **Unchanged files** are skipped by their ETag; a daily run with nothing new takes about 16 seconds to find that out.
- **Each file loads completely or not at all**, and a stale copy of a file is ignored.
- **Layout changes stop the load.** EIA has split hydro, solar and wind into more columns since 2024; both layouts map to
  the same fuels, and an unknown one raises an error. So does a web page in place of data.
- **Bad figures:** demand of zero, or below a fifth or above four times the operator's median, becomes null.
- **Late weather:** NOAA is about a week behind. When it arrives, the hours it belongs to are rebuilt.
- **Checks (13 in dbt):** unique keys, no missing hours, weather coverage, and the incremental table matching raw.

## Run

Needs PostgreSQL 17 and Python 3.12. The database is its own server on port 5434, with data in `.local/pg`. No API keys.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.lock
./scripts/db.sh start && ./scripts/db.sh load
.venv/bin/python -m pipeline.load                                # about 8 minutes the first time
(cd transform && DBT_PROFILES_DIR=. ../.venv/bin/dbt build)
.venv/bin/python -m pytest tests                                 # follows a revision from file to marts
```

### Daily updates (off by default)

```bash
./scripts/schedule.sh run            # update once, now
./scripts/schedule.sh on 17:00       # update every day at 17:00 (macOS); "off" stops it, "status" shows the last run
```

Each update is one Airflow run that ends when the work is done, so nothing stays running in between. On the first of the
month it asks about every file since 2024 instead of only recent ones. "on" hasn't been tried yet; "run" has.

Airflow 3: `AIRFLOW=/path/to/airflow ./orchestration/airflow.sh standalone`, or one run with `dags test gridwatch_daily`.

## Worth knowing

- California's operator (CISO) forecasts about 9% below the demand EIA reports, month after month, so the two probably
  measure different things. Its forecast isn't a fair target without correcting for that.
- Weather is a plain average of each operator's main cities, not weighted by population.
- Times are the end of each hour, in UTC.
