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

from pyspark.sql import functions as F

RAW  = '/Volumes/workspace/landing/raw'
CKPT = '/Volumes/workspace/landing/checkpoints'

CUST = ('customer_id string, first_name string, last_name string, email string, phone string, '
        'date_of_birth string, country_code string, loyalty_tier string, loyalty_points string, '
        'signup_date string, updated_at string, is_deleted string')
AIR = ('airport_code string, icao_code string, name string, city string, country_code string, '
       'latitude string, longitude string, timezone string, elevation_ft string')

def bronze_files(source, fmt, schema):
    r = (spark.readStream.format('cloudFiles')
         .option('cloudFiles.format', fmt)
         .option('rescuedDataColumn', '_rescued_data'))     # surprises land here instead of failing the job
    if fmt == 'csv':
        r = r.option('header', 'true')
    df = (r.schema(schema).load(f'{RAW}/{source}/')
          .select('*',
                  F.col('_metadata.file_path').alias('_source_file'),
                  F.to_date(F.regexp_extract(F.col('_metadata.file_path'), r'ingest_date=(\d{4}-\d{2}-\d{2})', 1)).alias('_batch_date'),
                  F.current_timestamp().alias('_ingest_ts')))
    (df.writeStream.option('checkpointLocation', f'{CKPT}/bronze/{source}')
       .trigger(availableNow=True).toTable(f'workspace.bronze.{source}').awaitTermination())

bronze_files('customers', 'json', CUST)
bronze_files('airports', 'csv', AIR)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*), max(_batch_date), min(_batch_date) FROM workspace.bronze.customers

# COMMAND ----------

