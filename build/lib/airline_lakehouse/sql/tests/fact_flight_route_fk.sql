-- severity: error
-- description: every fact_flight.route_key exists in dim_route (no orphans)
SELECT f.flight_key FROM ${gold}.fact_flight f LEFT JOIN ${gold}.dim_route r ON r.route_key = f.route_key WHERE r.route_key IS NULL
