CREATE TABLE IF NOT EXISTS ${gold}.dim_date (
  date_key INT NOT NULL, full_date DATE, year INT, quarter INT, month INT, month_name STRING, week_of_year INT,
  day_of_month INT, day_of_week INT, day_name STRING, is_weekend BOOLEAN, fiscal_year INT, fiscal_quarter INT
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${gold}.dim_airport (
  airport_key BIGINT NOT NULL, airport_code STRING, icao_code STRING, name STRING, city STRING, country_code STRING,
  latitude DOUBLE, longitude DOUBLE, timezone STRING, elevation_ft INT, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${gold}.dim_aircraft (
  aircraft_key BIGINT NOT NULL, tail_number STRING, aircraft_type STRING, manufacturer STRING,
  seats_economy INT, seats_premium INT, seats_business INT, seats_total INT, delivery_date DATE, status STRING, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${gold}.dim_route (
  route_key BIGINT NOT NULL, origin_code STRING, destination_code STRING, origin_country STRING, destination_country STRING,
  is_domestic BOOLEAN, distance_km DOUBLE, route_name STRING, _updated_ts TIMESTAMP
) USING DELTA ${tblprops};

CREATE TABLE IF NOT EXISTS ${gold}.dim_fare_class (
  fare_class_key INT NOT NULL, fare_class_code STRING, cabin STRING, fare_family STRING
) USING DELTA ${tblprops};

-- SCD Type 2. No raw PII: hashed email, last-4 phone, birth year only (data minimisation).
CREATE TABLE IF NOT EXISTS ${gold}.dim_customer (
  customer_key BIGINT NOT NULL, customer_id STRING NOT NULL, email_sha256 STRING, phone_last4 STRING, birth_year INT,
  country_code STRING, loyalty_tier STRING, signup_date DATE, is_active BOOLEAN,
  valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP NOT NULL, is_current BOOLEAN NOT NULL
) USING DELTA ${tblprops};

-- Unknown / late-arriving members so facts never lose rows to inner-join misses
INSERT INTO ${gold}.dim_aircraft VALUES (-1, 'UNKNOWN', 'UNKNOWN', 'UNKNOWN', 0, 0, 0, 0, NULL, 'UNKNOWN', current_timestamp());

INSERT INTO ${gold}.dim_customer VALUES (-1, 'UNKNOWN', NULL, NULL, NULL, NULL, 'UNKNOWN', NULL, false,
  TIMESTAMP'1900-01-01 00:00:00', TIMESTAMP'9999-12-31 23:59:59', true);

INSERT INTO ${gold}.dim_fare_class VALUES
  (-1, 'UNKNOWN', 'UNKNOWN', 'UNKNOWN'),
  (1, 'Y', 'ECONOMY', 'FLEX'), (2, 'B', 'ECONOMY', 'STANDARD'), (3, 'M', 'ECONOMY', 'SAVER'),
  (4, 'W', 'PREMIUM_ECONOMY', 'FLEX'), (5, 'J', 'BUSINESS', 'FLEX'), (6, 'C', 'BUSINESS', 'STANDARD'), (7, 'F', 'FIRST', 'FLEX');


-- Grain: one row per flight leg operated/scheduled (flight_number x flight_date x origin x destination)
CREATE TABLE IF NOT EXISTS ${gold}.fact_flight (
  flight_key STRING NOT NULL, date_key INT, route_key BIGINT, aircraft_key BIGINT,
  flight_number STRING, flight_date DATE, origin STRING, destination STRING, tail_number STRING,
  scheduled_departure_ts TIMESTAMP, scheduled_arrival_ts TIMESTAMP, actual_departure_ts TIMESTAMP, actual_arrival_ts TIMESTAMP,
  status STRING, delay_code STRING, gate STRING, terminal STRING, diverted_to STRING, cancel_reason STRING,
  dep_delay_min INT, arr_delay_min INT, is_cancelled BOOLEAN, is_diverted BOOLEAN, is_on_time BOOLEAN,
  pax_boarded INT, seats_capacity INT, _loaded_ts TIMESTAMP
) USING DELTA ${tblprops};

-- Grain: one row per passenger per flight segment on a booking
CREATE TABLE IF NOT EXISTS ${gold}.fact_booking_segment (
  segment_id STRING NOT NULL, pnr STRING, passenger_seq INT, flight_key STRING, flight_date DATE, flight_date_key INT,
  route_key BIGINT, customer_key BIGINT, fare_class_key INT, channel STRING, currency STRING,
  base_fare DECIMAL(12,2), taxes DECIMAL(12,2), ancillary DECIMAL(12,2), gross_amount_local DECIMAL(14,2),
  gross_amount_inr DECIMAL(16,2), booking_status STRING, is_cancelled BOOLEAN,
  booking_ts TIMESTAMP, booking_date DATE, days_to_departure INT, _loaded_ts TIMESTAMP
) USING DELTA ${tblprops};

-- Grain: route x flight_date. Serves the executive OTP / load-factor / RASK dashboards.
CREATE TABLE IF NOT EXISTS ${gold}.agg_route_daily (
  flight_date DATE NOT NULL, route_key BIGINT NOT NULL, origin STRING, destination STRING, distance_km DOUBLE,
  scheduled_flights BIGINT, cancelled_flights BIGINT, diverted_flights BIGINT, operated_flights BIGINT, on_time_flights BIGINT,
  otp_pct DOUBLE, avg_arr_delay_min DOUBLE, pax_boarded BIGINT, seats_available BIGINT, load_factor_pct DOUBLE,
  tickets_sold BIGINT, revenue_inr DECIMAL(18,2), rask_inr DOUBLE, _loaded_ts TIMESTAMP
) USING DELTA ${tblprops};
