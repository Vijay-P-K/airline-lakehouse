-- Routes are discovered from operations + sales (union), enriched with airport geography.
MERGE INTO ${gold}.dim_route AS t
USING (
  WITH routes AS (
    SELECT DISTINCT origin AS o, destination AS d FROM ${silver}.flights
    UNION
    SELECT DISTINCT origin, destination FROM ${silver}.booking_segments
  )
  SELECT
    xxhash64(r.o, r.d) AS route_key, r.o AS origin_code, r.d AS destination_code,
    a.country_code AS origin_country, b.country_code AS destination_country,
    coalesce(a.country_code = b.country_code, false) AS is_domestic,
    round(2 * 6371 * asin(sqrt(
        pow(sin(radians(b.latitude - a.latitude) / 2), 2)
        + cos(radians(a.latitude)) * cos(radians(b.latitude)) * pow(sin(radians(b.longitude - a.longitude) / 2), 2)
    )), 1) AS distance_km,
    concat(r.o, '-', r.d) AS route_name, current_timestamp() AS _updated_ts
  FROM routes r
  LEFT JOIN ${silver}.airports a ON a.airport_code = r.o
  LEFT JOIN ${silver}.airports b ON b.airport_code = r.d
) AS s
ON t.route_key = s.route_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
