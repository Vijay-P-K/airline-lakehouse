# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
display(dbutils.fs.ls('/Volumes/workspace/landing/raw/flight_events/ingest_date=2026-12-0/'))

# COMMAND ----------

from pyspark.sql import functions as F

RAW  = '/Volumes/workspace/landing/raw'
CKPT = '/Volumes/workspace/landing/checkpoints'

def bronze_events(domain):
    df = (spark.readStream.format('cloudFiles')
          .option('cloudFiles.format', 'text')              # one raw JSON line per row, in column `value`
          .load(f'{RAW}/{domain}_events/')
          .select('value',
                  F.col('_metadata.file_path').alias('_source_file'),
                  F.current_timestamp().alias('_ingest_ts'),
                  F.current_date().alias('_ingest_date')))
    (df.writeStream
       .option('checkpointLocation', f'{CKPT}/bronze/{domain}')
       .trigger(availableNow=True)
       .toTable(f'workspace.bronze.{domain}_events')
       .awaitTermination())

bronze_events('flight')
bronze_events('booking')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS rows, count(DISTINCT _source_file) AS files FROM workspace.bronze.flight_events;
# MAGIC SELECT value FROM workspace.bronze.flight_events LIMIT 3;

# COMMAND ----------

