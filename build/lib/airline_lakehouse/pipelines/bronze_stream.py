"""Bronze event ingestion: raw text lines (files) or Kafka topics -> bronze.{domain}_events (append log)."""
"""Bronze event ingestion: raw text lines -> bronze.{domain}_events (Auto Loader, append log)."""
import argparse
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ._base import files_to_bronze, on_databricks, read_files
from ..config import load_settings
from ..local_spark import get_spark

KAFKA_CONNECTOR = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.2'

from ._base import files_to_bronze, read_files
from ..config import load_settings


def _trigger(trigger):
    return {'availableNow': True} if trigger == 'availableNow' else {'processingTime': trigger}


def kafka_options(settings, topic):
    # On AWS MSK add the IAM options (kafka.security.protocol=SASL_SSL, kafka.sasl.mechanism=AWS_MSK_IAM,
    # kafka.sasl.jaas.config='software.amazon.msk.auth.iam.IAMLoginModule required;',
    # kafka.sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler)
    # and run where the cluster's instance profile can reach MSK; nothing else changes.
    return {'kafka.bootstrap.servers': settings.kafka_bootstrap, 'subscribe': topic,
            'startingOffsets': 'earliest', 'maxOffsetsPerTrigger': '200000', 'failOnDataLoss': 'false'}


def to_bronze(kafka_df, run_id):
    """Kafka batch -> the same immutable-log shape as files_to_bronze; keeps topic/partition/offset
    (and the message key) on every Bronze row for lineage and replay."""
    return kafka_df.select(F.col('topic').alias('kafka_topic'), F.col('partition').alias('kafka_partition'),
                           F.col('offset').alias('kafka_offset'), F.col('timestamp').alias('kafka_ts'),
                           F.col('key').cast('string').alias('kafka_key'), F.col('value').cast('string').alias('value'),
                           F.lit(None).cast('string').alias('_source_file'),
                           F.current_timestamp().alias('_ingest_ts'), F.current_date().alias('_ingest_date'),
                           F.lit(run_id).alias('_run_id'))


def run(spark, settings, topics, trigger='availableNow', source='files', run_id=None):
    if source not in ('files', 'kafka'):
        raise ValueError(f'unsupported source {source!r}: expected files or kafka')
    run_id = run_id or uuid.uuid4().hex
    for domain in topics:
        topic = f'{domain}.events.v1'
        raw = (spark.readStream.format('kafka').options(**kafka_options(settings, topic)).load()
               if source == 'kafka' else read_files(spark, settings, domain))
        bronze = to_bronze(raw, run_id) if source == 'kafka' else files_to_bronze(raw, topic, run_id)
        (bronze.writeStream
              .option('checkpointLocation', settings.checkpoint(f'bronze/{domain}' + ('-kafka' if source == 'kafka' else '')))
              .trigger(**_trigger(trigger))
              .toTable(settings.table('bronze', f'{domain}_events'))
              .awaitTermination())
        print(f'bronze_stream: {domain} drained from {source}')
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
    spark = (SparkSession.builder.getOrCreate() if on_databricks()  # runtime ships Delta (+ Kafka connector)
             else get_spark('bronze_stream', [KAFKA_CONNECTOR] if a.source == 'kafka' else []))
    run(spark, load_settings(a.env),
    run(SparkSession.builder.getOrCreate(), load_settings(a.env),
        [t.strip() for t in a.topics.split(',') if t.strip()], a.trigger, a.source)
