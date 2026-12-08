"""Silver batch: reference sources (customers, airports, ...) bronze -> silver with DQ gates.

Each source: parse/clean -> apply_rules -> quarantine + audit -> circuit breaker (5%) ->
latest-wins per natural key -> merge upsert into silver.{name}.
"""
import argparse
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from ..config import load_settings
from ..quality.engine import apply_rules, load_rules, metrics, split_valid_invalid
from ..quality.ops import DataQualityError, write_dq_results, write_quarantine
from ..schemas.batch_sources import SOURCES
from ..utils.delta_ops import merge_upsert

SALT = 'demo-salt'      # demo only. Real projects: dbutils.secrets.get('airline', 'pii_salt')
QUARANTINE_LIMIT_PCT = 5.0


def _customers(bronze):
    email = F.lower(F.trim('email'))
    return bronze.select(
        F.trim('customer_id').alias('customer_id'), F.initcap(F.trim('first_name')).alias('first_name'),
        F.initcap(F.trim('last_name')).alias('last_name'), email.alias('email'),
        F.sha2(F.concat(email, F.lit(SALT)), 256).alias('email_sha256'),
        F.regexp_replace('phone', '[^0-9+]', '').alias('phone'), F.to_date('date_of_birth').alias('date_of_birth'),
        F.upper(F.trim('country_code')).alias('country_code'), F.upper(F.trim('loyalty_tier')).alias('loyalty_tier'),
        F.col('loyalty_points').cast('int').alias('loyalty_points'), F.to_date('signup_date').alias('signup_date'),
        F.to_timestamp('updated_at').alias('updated_at'), (F.lower('is_deleted') == 'true').alias('is_deleted'),
        '_batch_date', F.current_timestamp().alias('_updated_ts'))


def _airports(bronze):
    return bronze.select(
        F.upper(F.trim('airport_code')).alias('airport_code'), 'icao_code', 'name', 'city',
        F.upper(F.trim('country_code')).alias('country_code'),
        F.col('latitude').cast('double').alias('latitude'), F.col('longitude').cast('double').alias('longitude'),
        'timezone', F.col('elevation_ft').cast('int').alias('elevation_ft'),
        '_batch_date', F.current_timestamp().alias('_updated_ts'))


def _fleet(bronze):
    return bronze.select(
        F.upper(F.trim('tail_number')).alias('tail_number'), 'aircraft_type', 'manufacturer',
        F.col('seats_economy').cast('int').alias('seats_economy'),
        F.col('seats_premium').cast('int').alias('seats_premium'),
        F.col('seats_business').cast('int').alias('seats_business'),
        F.to_date('delivery_date').alias('delivery_date'), F.upper(F.trim('status')).alias('status'),
        '_batch_date', F.current_timestamp().alias('_updated_ts'))


def _fx(bronze):
    return bronze.select(
        F.to_date('rate_date').alias('rate_date'), F.upper(F.trim('currency')).alias('currency'),
        F.col('inr_per_unit').cast('decimal(18,6)').alias('inr_per_unit'),
        '_batch_date', F.current_timestamp().alias('_updated_ts'))


TRANSFORMS = {'customers': _customers, 'airports': _airports, 'aircraft_fleet': _fleet, 'fx_rates': _fx}
UPDATE_CONDITION = {'customers': 's.updated_at > t.updated_at'}   # stale snapshots never rewrite


def _latest_per_key(valid, src):
    w = Window.partitionBy(*src.keys).orderBy(*[F.col(c).desc() for c in src.order_by])
    return (valid.drop('_dq_errors', '_dq_warnings')
                .withColumn('rn', F.row_number().over(w)).where(F.col('rn') == 1).drop('rn'))


def process_source(spark, settings, src, as_of=None, run_id='manual'):
    """Clean + DQ-check one bronze batch (_batch_date == as_of) and upsert it into silver."""
    bronze = spark.table(settings.table('bronze', src.name))
    if as_of is not None:
        bronze = bronze.where(F.col('_batch_date') == F.lit(as_of).cast('date'))
    parsed = TRANSFORMS[src.name](bronze)
    rules = load_rules(src.name)
    checked = apply_rules(parsed, rules).cache()
    try:
        valid, invalid = split_valid_invalid(checked)
        m = metrics(checked, rules)
        record = F.to_json(F.struct(*[F.col(c) for c in parsed.columns]))
        write_quarantine(settings, invalid, src.name, run_id, record=record)
        write_dq_results(spark, settings, 'silver_batch', src.name, run_id, m)
        if 100.0 * m['quarantined'] / max(m['total'], 1) > QUARANTINE_LIMIT_PCT:
            raise DataQualityError(f'{src.name}: too many rejected rows; Silver left untouched')
        merge_upsert(spark, _latest_per_key(valid, src), settings.table('silver', src.name),
                     src.keys, update_condition=UPDATE_CONDITION.get(src.name))
        return m
    finally:
        checked.unpersist()


def run(spark, settings, run_id=None):
    run_id = run_id or uuid.uuid4().hex
    for src in SOURCES.values():
        row = spark.table(settings.table('bronze', src.name)).agg(F.max('_batch_date')).first()
        as_of = row[0]
        m = process_source(spark, settings, src, as_of.isoformat() if as_of else None, run_id)
        print(f"silver_batch[{src.name}]: {m['total']} rows, {m['quarantined']} quarantined")


def main(argv=None):
    p = argparse.ArgumentParser(prog='silver_batch')
    p.add_argument('--env')
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env))
m = metrics(checked, rules)                              # total, quarantined, failures per rule
write_quarantine(settings, invalid, name, run_id, record_json)
write_dq_results(spark, settings, 'silver_batch', name, run_id, m)
if 100.0 * m['quarantined'] / max(m['total'], 1) > 5.0:  # circuit breaker
    raise DataQualityError(f'{name}: too many rejected rows; Silver left untouched')
merge_upsert(spark, latest_per_key(valid), silver_tbl, keys,
             update_condition='s.updated_at > t.updated_at')   # only changed customers are rewritten
