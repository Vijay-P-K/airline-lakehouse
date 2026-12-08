CREATE TABLE IF NOT EXISTS ${silver}.flight_events (
  event_id STRING NOT NULL, event_type STRING, event_ts TIMESTAMP, event_date DATE, schema_version STRING,
  flight_key STRING, flight_number STRING, flight_date DATE, origin STRING, destination STRING, tail_number STRING,
  scheduled_departure_ts TIMESTAMP, scheduled_arrival_ts TIMESTAMP, actual_ts TIMESTAMP,
  delay_minutes INT, delay_code STRING, gate STRING, terminal STRING, pax_count INT,
  diverted_to STRING, cancel_reason STRING,
  kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, _ingest_ts TIMESTAMP, _processed_ts TIMESTAMP
) USING DELTA PARTITIONED BY (event_date) ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.flights (
  flight_key STRING NOT NULL, flight_number STRING, flight_date DATE, origin STRING, destination STRING, tail_number STRING,
  scheduled_departure_ts TIMESTAMP, scheduled_arrival_ts TIMESTAMP, actual_departure_ts TIMESTAMP, actual_arrival_ts TIMESTAMP,
  status STRING, status_rank INT, delay_minutes_dep INT, delay_minutes_arr INT, delay_code STRING,
  gate STRING, terminal STRING, pax_boarded INT, diverted_to STRING, cancel_reason STRING,
  last_event_ts TIMESTAMP, last_event_id STRING, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.bookings (
  pnr STRING NOT NULL, customer_id STRING, channel STRING, currency STRING, booking_ts TIMESTAMP, status STRING,
  total_amount DECIMAL(14,2), pax_count INT, segment_count INT,
  last_event_type STRING, last_event_ts TIMESTAMP, last_event_id STRING, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.booking_segments (
  segment_id STRING NOT NULL, pnr STRING NOT NULL, passenger_seq INT, flight_number STRING, flight_date DATE,
  origin STRING, destination STRING, flight_key STRING, fare_class STRING,
  base_fare DECIMAL(12,2), taxes DECIMAL(12,2), ancillary DECIMAL(12,2), currency STRING, channel STRING,
  customer_id STRING, booking_status STRING, booking_ts TIMESTAMP, last_event_ts TIMESTAMP, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.airports (
  airport_code STRING NOT NULL, icao_code STRING, name STRING, city STRING, country_code STRING,
  latitude DOUBLE, longitude DOUBLE, timezone STRING, elevation_ft INT, _batch_date DATE, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.aircraft_fleet (
  tail_number STRING NOT NULL, aircraft_type STRING, manufacturer STRING, seats_economy INT, seats_premium INT,
  seats_business INT, delivery_date DATE, status STRING, _batch_date DATE, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${silver}.fx_rates (
  rate_date DATE NOT NULL, currency STRING NOT NULL, inr_per_unit DECIMAL(18,6), _batch_date DATE, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

-- PII zone: restricted by Unity Catalog grants (pii_readers only). Gold never exposes raw PII.
CREATE TABLE IF NOT EXISTS ${silver}.customers (
  customer_id STRING NOT NULL, first_name STRING, last_name STRING, email STRING, email_sha256 STRING, phone STRING,
  date_of_birth DATE, country_code STRING, loyalty_tier STRING, loyalty_points INT, signup_date DATE,
  updated_at TIMESTAMP, is_deleted BOOLEAN, _batch_date DATE, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};
