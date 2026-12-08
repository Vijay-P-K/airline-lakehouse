-- severity: error
-- description: fact_flight grain is one row per flight_key
SELECT flight_key, count(*) AS n FROM ${gold}.fact_flight GROUP BY flight_key HAVING count(*) > 1
