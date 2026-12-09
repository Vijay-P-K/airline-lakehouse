"""Placeholder DAG: the airline pipeline DAGs land here (Databricks jobs, sensors, Slack alerts)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator

with DAG(
    dag_id="airline_placeholder",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["placeholder"],
) as dag:
    EmptyOperator(task_id="noop")
