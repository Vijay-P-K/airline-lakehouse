CREATE TABLE IF NOT EXISTS ${bronze}.flight_events (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, kafka_key STRING,
  value STRING, _source_file STRING, _ingest_ts TIMESTAMP, _ingest_date DATE, _run_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${bronze}.booking_events (
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, kafka_key STRING,
  value STRING, _source_file STRING, _ingest_ts TIMESTAMP, _ingest_date DATE, _run_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${bronze}.customers (
  customer_id STRING, first_name STRING, last_name STRING, email STRING, phone STRING,
  date_of_birth STRING, country_code STRING, loyalty_tier STRING, loyalty_points STRING,
  signup_date STRING, updated_at STRING, is_deleted STRING,
  _rescued_data STRING, _source_file STRING, _batch_date DATE, _ingest_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${bronze}.airports (
  airport_code STRING, icao_code STRING, name STRING, city STRING, country_code STRING,
  latitude STRING, longitude STRING, timezone STRING, elevation_ft STRING,
  _rescued_data STRING, _source_file STRING, _batch_date DATE, _ingest_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${bronze}.aircraft_fleet (
  tail_number STRING, aircraft_type STRING, manufacturer STRING, seats_economy STRING,
  seats_premium STRING, seats_business STRING, delivery_date STRING, status STRING,
  _rescued_data STRING, _source_file STRING, _batch_date DATE, _ingest_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${bronze}.fx_rates (
  rate_date STRING, currency STRING, inr_per_unit STRING,
  _rescued_data STRING, _source_file STRING, _batch_date DATE, _ingest_ts TIMESTAMP
) USING DELTA;
