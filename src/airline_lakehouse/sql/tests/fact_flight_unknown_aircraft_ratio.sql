-- severity: warn
-- description: >2% of flights mapped to the UNKNOWN aircraft member signals a fleet-feed problem
SELECT round(100.0 * avg(CASE WHEN aircraft_key = -1 THEN 1 ELSE 0 END), 2) AS unknown_pct
FROM ${gold}.fact_flight HAVING avg(CASE WHEN aircraft_key = -1 THEN 1 ELSE 0 END) > 0.02
