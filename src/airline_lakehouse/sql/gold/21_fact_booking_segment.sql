MERGE INTO ${gold}.fact_booking_segment AS t
USING (
  WITH fx AS (  -- as-of FX: a rate is valid until the next fixing (weekends/holidays have no fixing)
    SELECT currency, rate_date AS valid_from,
           coalesce(lead(rate_date) OVER (PARTITION BY currency ORDER BY rate_date), DATE'9999-12-31') AS valid_to,
           inr_per_unit
    FROM ${silver}.fx_rates
  )
  SELECT
    sg.segment_id, sg.pnr, sg.passenger_seq, sg.flight_key, sg.flight_date,
    CAST(date_format(sg.flight_date, 'yyyyMMdd') AS INT) AS flight_date_key,
    r.route_key,
    coalesce(c.customer_key, -1) AS customer_key,          -- point-in-time SCD2 lookup
    coalesce(fc.fare_class_key, -1) AS fare_class_key,
    sg.channel, sg.currency, sg.base_fare, sg.taxes, sg.ancillary,
    sg.base_fare + sg.taxes + sg.ancillary AS gross_amount_local,
    CAST(round((sg.base_fare + sg.taxes + sg.ancillary) * coalesce(x.inr_per_unit, CASE WHEN sg.currency = 'INR' THEN 1 END), 2)
         AS DECIMAL(16, 2)) AS gross_amount_inr,
    sg.booking_status, sg.booking_status = 'CANCELLED' AS is_cancelled,
    sg.booking_ts, CAST(sg.booking_ts AS DATE) AS booking_date,
    datediff(sg.flight_date, CAST(sg.booking_ts AS DATE)) AS days_to_departure,
    current_timestamp() AS _loaded_ts
  FROM ${silver}.booking_segments sg
  JOIN ${gold}.dim_route r ON r.origin_code = sg.origin AND r.destination_code = sg.destination
  LEFT JOIN ${gold}.dim_customer c
         ON c.customer_id = sg.customer_id AND sg.booking_ts >= c.valid_from AND sg.booking_ts < c.valid_to
  LEFT JOIN ${gold}.dim_fare_class fc ON fc.fare_class_code = sg.fare_class
  LEFT JOIN fx x ON x.currency = sg.currency AND CAST(sg.booking_ts AS DATE) >= x.valid_from AND CAST(sg.booking_ts AS DATE) < x.valid_to
  WHERE sg._updated_ts >= TIMESTAMP'${start_ts}'
) AS s
ON t.segment_id = s.segment_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
