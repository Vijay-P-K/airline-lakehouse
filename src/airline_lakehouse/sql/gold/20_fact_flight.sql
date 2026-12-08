MERGE INTO ${gold}.fact_flight AS t
USING (
  SELECT
    f.flight_key, CAST(date_format(f.flight_date, 'yyyyMMdd') AS INT) AS date_key, r.route_key,
    coalesce(a.aircraft_key, -1) AS aircraft_key,
    f.flight_number, f.flight_date, f.origin, f.destination, f.tail_number,
    f.scheduled_departure_ts, f.scheduled_arrival_ts, f.actual_departure_ts, f.actual_arrival_ts,
    f.status, f.delay_code, f.gate, f.terminal, f.diverted_to, f.cancel_reason,
    f.delay_minutes_dep AS dep_delay_min, f.delay_minutes_arr AS arr_delay_min,
    f.status = 'CANCELLED' AS is_cancelled, f.status = 'DIVERTED' AS is_diverted,
    -- OTP: arrived within 15 minutes of schedule (US DOT definition); NULL until the flight has arrived
    CASE WHEN f.status = 'ARRIVED' THEN coalesce(f.delay_minutes_arr, 0) <= 15 END AS is_on_time,
    f.pax_boarded, coalesce(a.seats_total, 0) AS seats_capacity, current_timestamp() AS _loaded_ts
  FROM ${silver}.flights f
  JOIN ${gold}.dim_route r ON r.origin_code = f.origin AND r.destination_code = f.destination
  LEFT JOIN ${gold}.dim_aircraft a ON a.tail_number = f.tail_number
  WHERE f._updated_ts >= TIMESTAMP'${start_ts}'
) AS s
ON t.flight_key = s.flight_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
