-- Recomputes the [start_date, end_date] window; MERGE + NOT MATCHED BY SOURCE keeps it atomic and idempotent.
MERGE INTO ${gold}.agg_route_daily AS t
USING (
  WITH ops AS (
    SELECT flight_date, route_key,
           count(*) AS scheduled_flights,
           count_if(is_cancelled) AS cancelled_flights,
           count_if(is_diverted) AS diverted_flights,
           count_if(status = 'ARRIVED') AS operated_flights,
           count_if(is_on_time) AS on_time_flights,
           avg(CASE WHEN status = 'ARRIVED' THEN arr_delay_min END) AS avg_arr_delay_min,
           sum(coalesce(pax_boarded, 0)) AS pax_boarded,
           sum(CASE WHEN status IN ('ARRIVED', 'DIVERTED') THEN seats_capacity ELSE 0 END) AS seats_available
    FROM ${gold}.fact_flight
    WHERE flight_date BETWEEN DATE'${start_date}' AND DATE'${end_date}'
    GROUP BY flight_date, route_key
  ),
  sales AS (
    SELECT flight_date, route_key, count(*) AS tickets_sold, sum(gross_amount_inr) AS revenue_inr
    FROM ${gold}.fact_booking_segment
    WHERE NOT is_cancelled AND flight_date BETWEEN DATE'${start_date}' AND DATE'${end_date}'
    GROUP BY flight_date, route_key
  )
  SELECT
    o.flight_date, o.route_key, r.origin_code AS origin, r.destination_code AS destination, r.distance_km,
    o.scheduled_flights, o.cancelled_flights, o.diverted_flights, o.operated_flights, o.on_time_flights,
    round(100.0 * o.on_time_flights / nullif(o.operated_flights, 0), 2) AS otp_pct,
    round(o.avg_arr_delay_min, 1) AS avg_arr_delay_min, o.pax_boarded, o.seats_available,
    round(100.0 * o.pax_boarded / nullif(o.seats_available, 0), 2) AS load_factor_pct,
    coalesce(s.tickets_sold, 0) AS tickets_sold, CAST(coalesce(s.revenue_inr, 0) AS DECIMAL(18, 2)) AS revenue_inr,
    -- RASK: revenue per available seat-kilometre (INR)
    round(coalesce(s.revenue_inr, 0) / nullif(o.seats_available * r.distance_km, 0), 4) AS rask_inr,
    current_timestamp() AS _loaded_ts
  FROM ops o
  JOIN ${gold}.dim_route r ON r.route_key = o.route_key
  LEFT JOIN sales s ON s.flight_date = o.flight_date AND s.route_key = o.route_key
) AS src
ON t.flight_date = src.flight_date AND t.route_key = src.route_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.flight_date BETWEEN DATE'${start_date}' AND DATE'${end_date}' THEN DELETE
