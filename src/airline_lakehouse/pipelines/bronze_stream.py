"""Bronze event ingestion: raw text lines -> bronze.{domain}_events (Auto Loader, append log)."""
import argparse
import uuid

from pyspark.sql import SparkSession

from ._base import files_to_bronze, read_files
from ..config import load_settings


def _trigger(trigger):
    return {'availableNow': True} if trigger == 'availableNow' else {'processingTime': trigger}


def run(spark, settings, topics, trigger='availableNow', source='files', run_id=None):
    if source != 'files':
        raise ValueError(f'unsupported source {source!r}: free edition ingests files only')
    run_id = run_id or uuid.uuid4().hex
    for domain in topics:
        bronze = files_to_bronze(read_files(spark, settings, domain), f'{domain}.events.v1', run_id)
        (bronze.writeStream
              .option('checkpointLocation', settings.checkpoint(f'bronze/{domain}'))
              .trigger(**_trigger(trigger))
              .toTable(settings.table('bronze', f'{domain}_events'))
              .awaitTermination())
        print(f'bronze_stream: {domain} drained')


def main(argv=None):
    p = argparse.ArgumentParser(prog='bronze_stream')
    p.add_argument('--env')
    p.add_argument('--source', default='files')
    p.add_argument('--topics', default='flight,booking')
    p.add_argument('--trigger', default='availableNow')
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env),
        [t.strip() for t in a.topics.split(',') if t.strip()], a.trigger, a.source)
