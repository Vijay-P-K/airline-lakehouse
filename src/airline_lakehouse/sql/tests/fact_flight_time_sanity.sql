-- severity: error
-- description: arrivals cannot precede departures; delays within plausible range
SELECT flight_key FROM ${gold}.fact_flight
WHERE (actual_arrival_ts IS NOT NULL AND actual_departure_ts IS NOT NULL AND actual_arrival_ts < actual_departure_ts)
   OR abs(coalesce(arr_delay_min, 0)) > 2880
