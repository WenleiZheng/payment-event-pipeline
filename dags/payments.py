from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG("payments", start_date=datetime(2026, 1, 1), schedule="@hourly", catchup=False,
         max_active_runs=1,  # two ingests must not share a checkpoint
         default_args={"retries": 2}) as dag:
    ingest, transform, reconcile = (
        BashOperator(task_id=name, bash_command=f"python -m pipeline.{name}")
        for name in ("ingest", "transform", "reconcile"))
    ingest >> transform >> reconcile
