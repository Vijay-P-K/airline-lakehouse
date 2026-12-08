"""Gold layer: star schema built from the SQL templates in sql/gold (MERGE-based, idempotent)."""
import argparse
from datetime import date, datetime

from pyspark.sql import SparkSession

from ..config import load_settings
from ..spark_utils import read_sql, render_sql, split_statements

STAGES = {'dims': ['10_dim_date', '11_dim_airport', '12_dim_aircraft', '14_dim_route', '15_dim_customer'],
          'facts': ['20_fact_flight', '21_fact_booking_segment'],
          'aggs': ['30_agg_route_daily']}


def build_params(settings, start_ts=None, end_date=None):
    start_ts = start_ts or datetime(1970, 1, 1)
    end_date = end_date or date.today()
    return settings.sql_params() | {
        'start_ts': start_ts.strftime('%Y-%m-%d %H:%M:%S'),
        'start_date': start_ts.date().isoformat(),
        'end_date': end_date.isoformat()}


def run_stage(spark, stage, params):
    for name in STAGES[stage]:
        for stmt in split_statements(render_sql(read_sql('gold', f'{name}.sql'), params)):
            spark.sql(stmt)
        print(f'gold/{stage}: {name} OK')


def run(spark, settings, start_ts=None, end_date=None):
    params = build_params(settings, start_ts, end_date)
    for stage in STAGES:
        run_stage(spark, stage, params)


def main(argv=None):
    p = argparse.ArgumentParser(prog='gold')
    p.add_argument('--env')
    p.add_argument('--start-ts', default=None, help='ISO timestamp; defaults to a full reload')
    p.add_argument('--end-date', default=None, help='ISO date; defaults to today')
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env),
        datetime.fromisoformat(a.start_ts) if a.start_ts else None,
        date.fromisoformat(a.end_date) if a.end_date else None)
