import argparse
import hashlib

from pyspark.sql import SparkSession

from ..config import load_settings
from ..spark_utils import list_sql_files, read_sql, render_sql, split_statements


def apply_migrations(spark, settings):
    tbl = settings.table('ops', 'schema_migrations')
    spark.sql(f'CREATE TABLE IF NOT EXISTS {tbl} (version STRING, checksum STRING, applied_ts TIMESTAMP) USING DELTA')
    applied = {r['version']: r['checksum'] for r in spark.table(tbl).collect()}
    for fname in sorted(list_sql_files('ddl')):                       # V001__..., V002__...
        version = fname.split('__')[0]
        text = read_sql('ddl', fname)
        checksum = hashlib.sha256(text.encode()).hexdigest()
        if version in applied:
            if applied[version] != checksum:
                raise RuntimeError(f'{fname} was edited after being applied: add a new V### file instead')
            continue
        for stmt in split_statements(render_sql(text, settings.sql_params())):
            spark.sql(stmt)
        spark.sql(f"INSERT INTO {tbl} VALUES ('{version}', '{checksum}', current_timestamp())")


def main(argv=None):
    p = argparse.ArgumentParser(prog='migrate')
    p.add_argument('--env', default=None)
    a = p.parse_args(argv)
    apply_migrations(SparkSession.builder.getOrCreate(), load_settings(a.env))
    print('migrate: OK')