"""Bronze reader helpers and the files->bronze column shape."""
import os

from pyspark.sql import functions as F


def on_databricks() -> bool:
    return os.environ.get('DATABRICKS_RUNTIME_VERSION') is not None


def read_files(spark, settings, domain):
    path = f'{settings.landing.rstrip("/")}/{domain}_events/'
    r = spark.readStream.format('cloudFiles').option('cloudFiles.format', 'text') if on_databricks() \
        else spark.readStream.format('text')
    return r.load(path)

def files_to_bronze(df, topic, run_id):
    """Raw text lines shaped like a Kafka log: append-only, immutable, replayable."""
    return df.select(F.lit(topic).alias('kafka_topic'), F.lit(0).alias('kafka_partition'),
                     F.lit(None).cast('bigint').alias('kafka_offset'), F.current_timestamp().alias('kafka_ts'),
                     F.lit(None).cast('string').alias('kafka_key'), F.col('value'),
                     F.col('_metadata.file_path').alias('_source_file'),
                     F.current_timestamp().alias('_ingest_ts'), F.current_date().alias('_ingest_date'),
                     F.lit(run_id).alias('_run_id'))