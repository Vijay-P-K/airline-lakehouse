"""Daily batch: Airflow orchestrates the Databricks Job stage-by-stage (bronze -> silver -> gold -> DQ gate).

Each task is a DatabricksRunNowOperator run of the single `airline_runner` job, selecting its stage
via the notebook's `stage` widget parameter. The DQ gate runs last: if it fails, the DAG fails.
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

GOLD_DATASET = Dataset('databricks://skyways/gold/agg_route_daily')   # airline_gold_refresh consumes this


def stage(task_id, name, outlets=None):
    return DatabricksRunNowOperator(task_id=task_id, databricks_conn_id='databricks_default',
                                    job_name='airline_runner', notebook_params={'stage': name},
                                    wait_for_termination=True, polling_period_seconds=30,
                                    outlets=outlets)


with DAG(
    dag_id='airline_batch_daily',
    schedule='0 2 * * *',
    start_date=pendulum.datetime(2026, 1, 1, tz='Asia/Kolkata'),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    tags=['airline', 'batch'],
    default_args={'owner': 'data-platform', 'retries': 2, 'retry_delay': timedelta(minutes=5),
                  'retry_exponential_backoff': True, 'execution_timeout': timedelta(hours=1)},
) as dag:
    bronze, silver = stage('bronze', 'bronze'), stage('silver', 'silver')
    gold = stage('gold', 'gold', outlets=[GOLD_DATASET])
    dq = stage('dq_gate', 'dq')
    bronze >> silver >> gold >> dq
