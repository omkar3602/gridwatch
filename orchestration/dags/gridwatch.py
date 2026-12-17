"""Daily: load what changed, rebuild the affected hours, run the checks. Monthly: ask about every file since 2024."""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

HOME = os.environ["GRIDWATCH_HOME"]
RETRY = {"retries": 3, "retry_delay": timedelta(minutes=10), "retry_exponential_backoff": True}   # both sites have bad moments


def steps(load_args=""):
    db = BashOperator(task_id="start_database", bash_command=f"cd {HOME} && (./scripts/db.sh psql -d gridwatch -c 'select 1' || ./scripts/db.sh start)")
    load = BashOperator(task_id="load", bash_command=f"cd {HOME} && .venv/bin/python -m pipeline.load {load_args}", execution_timeout=timedelta(hours=1), **RETRY)
    build = BashOperator(task_id="dbt_build", bash_command=f"cd {HOME}/transform && DBT_PROFILES_DIR=. ../.venv/bin/dbt build")
    page = BashOperator(task_id="summary_page", bash_command=f"cd {HOME} && .venv/bin/python -m pipeline.report")
    db >> load >> build >> page


# EIA republishes its files each morning, New York time.
with DAG("gridwatch_daily", schedule="0 17 * * *", start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1):
    steps()

with DAG("gridwatch_backfill", schedule="0 19 1 * *", start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1):
    steps("--all")
