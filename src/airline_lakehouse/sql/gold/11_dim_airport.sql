MERGE INTO ${gold}.dim_airport AS t
USING (
  SELECT xxhash64(airport_code) AS airport_key, airport_code, icao_code, name, city, country_code,
         latitude, longitude, timezone, elevation_ft, current_timestamp() AS _updated_ts
  FROM ${silver}.airports
) AS s
ON t.airport_key = s.airport_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
