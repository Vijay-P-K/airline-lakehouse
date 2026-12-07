# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F, Window

FLIGHT_SCHEMA = ('event_id string, event_type string, event_ts string, schema_version string, '
  'flight struct<flight_number:string, flight_date:string, origin:string, destination:string, tail_number:string, '
  'scheduled_departure_ts:string, scheduled_arrival_ts:string>, '
  'payload struct<actual_ts:string, delay_minutes:int, pax_count:int, cancel_reason:string>')

raw = spark.read.table('workspace.bronze.flight_events')
parsed = (raw.withColumn('j', F.from_json('value', FLIGHT_SCHEMA))
  .select('value',
    F.col('j.event_id').alias('event_id'), F.col('j.event_type').alias('event_type'),
    F.to_timestamp('j.event_ts').alias('event_ts'),
    F.col('j.flight.flight_number').alias('flight_number'), F.to_date('j.flight.flight_date').alias('flight_date'),
    F.col('j.flight.origin').alias('origin'), F.col('j.flight.destination').alias('destination'),
    F.col('j.flight.tail_number').alias('tail_number'),
    F.to_timestamp('j.payload.actual_ts').alias('actual_ts'),
    F.col('j.payload.delay_minutes').alias('delay_minutes'), F.col('j.payload.pax_count').alias('pax_count')))

valid = F.coalesce(
    F.col('event_id').isNotNull() & F.col('event_ts').isNotNull()
    & F.col('event_type').isin('SCHEDULED', 'DEPARTED', 'ARRIVED', 'CANCELLED')
    & F.col('origin').rlike('^[A-Z]{3}$') & F.col('destination').rlike('^[A-Z]{3}$')
    & (F.col('delay_minutes').isNull() | F.col('delay_minutes').between(-60, 1440)),
    F.lit(False))                      # NULL must never silently pass or vanish

good, bad = parsed.where(valid), parsed.where(~valid)

bad.select('value', F.lit('flight_events').alias('dataset'), F.current_timestamp().alias('quarantined_ts')) \
   .write.mode('overwrite').saveAsTable('workspace.ops.quarantine_flight')

good.dropDuplicates(['event_id']).write.mode('overwrite').saveAsTable('workspace.silver.flight_events')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT count(*) FROM workspace.bronze.flight_events) AS bronze_rows,
# MAGIC        (SELECT count(*) FROM workspace.silver.flight_events)  AS silver_rows,
# MAGIC        (SELECT count(*) FROM workspace.ops.quarantine_flight) AS quarantined;
# MAGIC -- SELECT value FROM workspace.ops.quarantine_flight LIMIT 5;   -- truncated JSON and the BL origin

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT value FROM workspace.ops.quarantine_flight LIMIT 5;   -- truncated JSON and the BL origin

# COMMAND ----------

RANK = {'SCHEDULED': 10, 'DEPARTED': 50, 'ARRIVED': 90, 'CANCELLED': 100}
rank = F.create_map(*[x for k, v in RANK.items() for x in (F.lit(k), F.lit(v))])

events = spark.read.table('workspace.silver.flight_events').withColumn('rank', rank[F.col('event_type')])
keys = ['flight_number', 'flight_date', 'origin', 'destination']

flights = events.groupBy(*keys).agg(
    F.max(F.struct('rank', 'event_type')).getField('event_type').alias('status'),
    F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('actual_ts'))).alias('actual_departure_ts'),
    F.max(F.when(F.col('event_type') == 'ARRIVED',  F.col('actual_ts'))).alias('actual_arrival_ts'),
    F.max(F.when(F.col('event_type') == 'ARRIVED',  F.col('delay_minutes'))).alias('arr_delay_min'),
    F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('pax_count'))).alias('pax_boarded'),
    F.max('tail_number').alias('tail_number'))

flights.write.mode('overwrite').saveAsTable('workspace.silver.flights')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT status, count(*) FROM workspace.silver.flights GROUP BY status

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT flight_number, flight_date, count(*) FROM workspace.silver.flights GROUP BY 1,2 HAVING count(*) > 1

# COMMAND ----------

# DBTITLE 1,silver_bookings_and_segements
BOOKING_SCHEMA = ('event_id string, event_type string, event_ts string, booking struct<pnr:string, customer_id:string, '
  'channel:string, currency:string, booking_ts:string, status:string, total_amount:double, pax_count:int, '
  'segments:array<struct<segment_id:string, passenger_seq:int, flight_number:string, flight_date:string, '
  'origin:string, destination:string, fare_class:string, base_fare:double, taxes:double, ancillary:double>>>')

b = (spark.read.table('workspace.bronze.booking_events')
     .withColumn('j', F.from_json('value', BOOKING_SCHEMA))
     .select('value', F.col('j.event_id').alias('event_id'), F.col('j.event_type').alias('event_type'),
             F.to_timestamp('j.event_ts').alias('event_ts'), 'j.booking.*')
     .withColumn('booking_ts', F.to_timestamp('booking_ts')))

ok = F.coalesce(F.col('event_id').isNotNull() & F.col('event_ts').isNotNull() & F.col('pnr').rlike('^[A-Z0-9]{6}$')
    & (F.col('total_amount') >= 0) & (F.size('segments') > 0)
    & F.col('status').isin('CONFIRMED', 'TICKETED', 'CHECKED_IN', 'CANCELLED'), F.lit(False))
good, bad = b.where(ok), b.where(~ok)
bad.select('value', F.lit('booking_events').alias('dataset'), F.current_timestamp().alias('quarantined_ts')) \
   .write.mode('overwrite').saveAsTable('workspace.ops.quarantine_booking')

w = Window.partitionBy('pnr').orderBy(F.col('event_ts').desc(), F.col('event_id').desc())
latest = good.withColumn('rn', F.row_number().over(w)).where('rn = 1').drop('rn')

latest.select('pnr', 'customer_id', 'channel', 'currency', 'booking_ts', 'status', 'total_amount', 'pax_count',
              F.size('segments').alias('segment_count'), F.col('event_ts').alias('last_event_ts')) \
      .write.mode('overwrite').saveAsTable('workspace.silver.bookings')

segs = (latest.select('pnr', 'customer_id', 'channel', 'currency', 'booking_ts',
                      F.col('status').alias('booking_status'), F.explode('segments').alias('s'))
        .select('pnr', 's.*', 'customer_id', 'channel', 'currency', 'booking_ts', 'booking_status')
        .withColumn('flight_date', F.to_date('flight_date'))
        .withColumn('flight_key', F.concat_ws('-', 'flight_number', F.date_format('flight_date', 'yyyyMMdd'), 'origin', 'destination')))
segs.write.mode('overwrite').saveAsTable('workspace.silver.booking_segments')

# COMMAND ----------

# DBTITLE 1,silver_customers
SALT = 'demo-salt'      # demo only. Real projects: dbutils.secrets.get('airline', 'pii_salt')
c = spark.read.table('workspace.bronze.customers')
email = F.lower(F.trim('email'))
clean = c.select(
    F.trim('customer_id').alias('customer_id'), F.initcap(F.trim('first_name')).alias('first_name'),
    F.initcap(F.trim('last_name')).alias('last_name'), email.alias('email'),
    F.sha2(F.concat(email, F.lit(SALT)), 256).alias('email_sha256'),
    F.regexp_replace('phone', '[^0-9+]', '').alias('phone'), F.to_date('date_of_birth').alias('date_of_birth'),
    F.upper(F.trim('country_code')).alias('country_code'), F.upper(F.trim('loyalty_tier')).alias('loyalty_tier'),
    F.col('loyalty_points').cast('int').alias('loyalty_points'), F.to_date('signup_date').alias('signup_date'),
    F.to_timestamp('updated_at').alias('updated_at'), (F.lower('is_deleted') == 'true').alias('is_deleted'), '_batch_date')

ok = F.coalesce(F.col('customer_id').rlike('^C[0-9]{7}$') & F.col('updated_at').isNotNull()
                & F.col('country_code').rlike('^[A-Z]{2}$'), F.lit(False))
w = Window.partitionBy('customer_id').orderBy(F.col('updated_at').desc(), F.col('_batch_date').desc())
clean.where(ok).withColumn('rn', F.row_number().over(w)).where('rn = 1').drop('rn') \
     .write.mode('overwrite').saveAsTable('workspace.silver.customers')

# COMMAND ----------



# COMMAND ----------

