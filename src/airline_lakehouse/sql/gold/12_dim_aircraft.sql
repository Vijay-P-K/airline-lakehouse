MERGE INTO ${gold}.dim_aircraft AS t
USING (
  SELECT xxhash64(tail_number) AS aircraft_key, tail_number, aircraft_type, manufacturer,
         seats_economy, seats_premium, seats_business,
         coalesce(seats_economy, 0) + coalesce(seats_premium, 0) + coalesce(seats_business, 0) AS seats_total,
         delivery_date, status, current_timestamp() AS _updated_ts
  FROM ${silver}.aircraft_fleet
) AS s
ON t.aircraft_key = s.aircraft_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
