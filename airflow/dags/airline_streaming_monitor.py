"""Streaming freshness monitor (every 10 minutes).

One query, one threshold: if bronze.flight_events has not received a row within
FRESHNESS_LIMIT_MINUTES, the task fails loudly. The simulator publishes every
10 minutes, so 30 = three missed cycles. Alerting (Slack callback) hangs off
the DAG failure later.
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import task

from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook

FRESHNESS_LIMIT_MINUTES = 30
SQL = ('SELECT timestampdiff(MINUTE, max(_ingest_ts), current_timestamp()) '
       'FROM workspace.bronze.flight_events')


@task
def check_flight_freshness():
    # databricks_default must carry the SQL warehouse http_path (extras) for the SQL hook.
    hook = DatabricksSqlHook(databricks_conn_id='databricks_default')
    with hook.get_conn() as conn, conn.cursor() as cursor:
        cursor.execute(SQL)
        lag_minutes = cursor.fetchone()[0]
    print(f'bronze.flight_events lag: {lag_minutes} minutes (limit {FRESHNESS_LIMIT_MINUTES})')
    if lag_minutes > FRESHNESS_LIMIT_MINUTES:
        raise AirflowException(f'bronze.flight_events is stale: {lag_minutes} min > {FRESHNESS_LIMIT_MINUTES} min')


with DAG(
    dag_id='airline_streaming_monitor',
    schedule='*/10 * * * *',
    start_date=pendulum.datetime(2026, 1, 1, tz='Asia/Kolkata'),
    catchup=False,
    max_active_runs=1,
    tags=['airline', 'monitor'],
    default_args={'owner': 'data-platform', 'retries': 0, 'execution_timeout': timedelta(minutes=5)},
) as dag:
    check_flight_freshness()
