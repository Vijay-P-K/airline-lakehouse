"""Downstream refresh: runs when Gold changes, not at a guessed time.

Triggered by the airline_batch_daily gold task's Dataset outlet
(databricks://skyways/gold/agg_route_daily) — the refresh fires as soon as
agg_route_daily is rewritten, whenever that happens.
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator

GOLD_DATASET = Dataset('databricks://skyways/gold/agg_route_daily')

with DAG(
    dag_id='airline_gold_refresh',
    schedule=[GOLD_DATASET],
    start_date=pendulum.datetime(2026, 1, 1, tz='Asia/Kolkata'),
    catchup=False,
    max_active_runs=1,
    tags=['airline', 'downstream'],
    default_args={'owner': 'data-platform', 'retries': 2, 'retry_delay': timedelta(minutes=5)},
) as dag:
    # placeholder: BI cache refresh, export drops, downstream notifications land here
    EmptyOperator(task_id='refresh_dashboards')
