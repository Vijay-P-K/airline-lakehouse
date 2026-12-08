# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.gold.dim_airport AS
# MAGIC SELECT xxhash64(airport_code) AS airport_key, upper(trim(airport_code)) AS airport_code, name, city, country_code,
# MAGIC        CAST(latitude AS DOUBLE) AS latitude, CAST(longitude AS DOUBLE) AS longitude
# MAGIC FROM workspace.bronze.airports
# MAGIC QUALIFY row_number() OVER (PARTITION BY airport_code ORDER BY _ingest_ts DESC) = 1;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.fact_flight AS
# MAGIC SELECT concat_ws('-', flight_number, date_format(flight_date, 'yyyyMMdd'), origin, destination) AS flight_key,
# MAGIC        flight_number, flight_date, origin, destination, tail_number, status, actual_departure_ts, actual_arrival_ts,
# MAGIC        arr_delay_min, pax_boarded, status = 'CANCELLED' AS is_cancelled,
# MAGIC        CASE WHEN status = 'ARRIVED' THEN coalesce(arr_delay_min, 0) <= 15 END AS is_on_time   -- OTP definition
# MAGIC FROM workspace.silver.flights;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.fact_booking_segment AS
# MAGIC SELECT segment_id, pnr, flight_key, flight_date, origin, destination, customer_id, fare_class,
# MAGIC        base_fare + taxes + ancillary AS gross_amount_inr, booking_status = 'CANCELLED' AS is_cancelled
# MAGIC FROM workspace.silver.booking_segments;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.gold.agg_route_daily AS
# MAGIC SELECT f.flight_date, f.origin, f.destination, count(*) AS flights, count_if(f.is_cancelled) AS cancelled,
# MAGIC        round(100.0 * count_if(f.is_on_time) / nullif(count_if(f.status = 'ARRIVED'), 0), 1) AS otp_pct,
# MAGIC        sum(f.pax_boarded) AS pax, any_value(r.revenue_inr) AS revenue_inr
# MAGIC FROM workspace.gold.fact_flight f
# MAGIC LEFT JOIN (SELECT flight_date, origin, destination, sum(gross_amount_inr) AS revenue_inr
# MAGIC            FROM workspace.gold.fact_booking_segment WHERE NOT is_cancelled GROUP BY ALL) r
# MAGIC        USING (flight_date, origin, destination)
# MAGIC GROUP BY f.flight_date, f.origin, f.destination;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM workspace.gold.fact_flight

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT origin, destination, sum(flights) AS flights, round(avg(otp_pct), 1) AS otp_pct, sum(revenue_inr) AS revenue_inr
# MAGIC FROM workspace.gold.agg_route_daily GROUP BY ALL ORDER BY revenue_inr DESC LIMIT 10;

# COMMAND ----------

