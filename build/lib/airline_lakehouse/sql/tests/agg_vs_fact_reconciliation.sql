-- severity: error
-- description: aggregate flight counts reconcile to fact_flight for the last 7 days
SELECT a.flight_date, a.agg_flights, f.fact_flights FROM
  (SELECT flight_date, sum(scheduled_flights) AS agg_flights FROM ${gold}.agg_route_daily GROUP BY flight_date) a
  JOIN (SELECT flight_date, count(*) AS fact_flights FROM ${gold}.fact_flight GROUP BY flight_date) f USING (flight_date)
WHERE a.flight_date >= date_sub(current_date(), 7) AND a.agg_flights <> f.fact_flights
