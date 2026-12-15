"""Hourly: check the streaming sink is fresh, then rebuild the dbt marts and run their tests."""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

ROOT = os.environ.get("EVENTFLOW_ROOT", os.path.expanduser("~/projects/eventflow"))

with DAG("eventflow_marts", start_date=datetime(2026, 1, 1), schedule="@hourly", catchup=False,
         default_args={"retries": 2, "retry_delay": timedelta(minutes=1)}) as dag:
    fresh = BashOperator(
        task_id="check_freshness",
        bash_command=("psql -h /tmp/evpg -p 5433 -U ev -d ev -At -c "
                      "\"select 1/(count(*)>0)::int from wiki_window_counts "
                      "where window_start > now() - interval '15 minutes'\""),
    )
    build = BashOperator(task_id="dbt_build",
                         bash_command=f"cd {ROOT}/dbt && {ROOT}/.venv/bin/dbt build --profiles-dir .")
    fresh >> build
