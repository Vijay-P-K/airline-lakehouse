"""Bronze batch ingestion for reference sources (customers, airports, ...) via Auto Loader."""
import argparse
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ._base import on_databricks
from ..config import load_settings
from ..schemas.batch_sources import SOURCES

log = logging.getLogger(__name__)

_META = [F.col('_metadata.file_path').alias('_source_file'),
         F.to_date(F.regexp_extract(F.col('_metadata.file_path'), r'ingest_date=(\d{4}-\d{2}-\d{2})', 1)).alias('_batch_date'),
         F.current_timestamp().alias('_ingest_ts')]


def _has_data(path):
    try:
        return os.path.isdir(path) and any(os.scandir(path))
    except OSError:               # filesystem not inspectable from here: let Spark decide
        return True


def _reader(spark, src, streaming):
    r = ((spark.readStream if streaming else spark.read)
         .format(src.format).option('rescuedDataColumn', '_rescued_data'))   # default source on Databricks is Delta!
    if src.format == 'csv':
        r = r.option('header', 'true')
    return r


def ingest(spark, settings, src):
    """Incrementally load landing/{src.name}/ into bronze.{src.name}; skips sources without files."""
    path = f'{settings.landing.rstrip("/")}/{src.name}'
    if not _has_data(path):
        log.info('bronze_batch: no landing files for %s yet - skipping', src.name)
        return
    df = (_reader(spark, src, on_databricks()).schema(src.schema).load(f'{path}/')
          .drop('ingest_date')        # partition-dir column; _batch_date already captures it from the path
          .select('*', *_META))
    if on_databricks():
        (df.writeStream
           .option('checkpointLocation', settings.checkpoint(f'bronze/{src.name}'))
           .trigger(availableNow=True)
           .toTable(settings.table('bronze', src.name))
           .awaitTermination())
    else:                        # local dev: plain batch read, append
        df.write.mode('append').saveAsTable(settings.table('bronze', src.name))
    print(f'bronze_batch: {src.name} drained')


def run(spark, settings):
    for src in SOURCES.values():
        ingest(spark, settings, src)


def main(argv=None):
    p = argparse.ArgumentParser(prog='bronze_batch')
    p.add_argument('--env')
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env))
