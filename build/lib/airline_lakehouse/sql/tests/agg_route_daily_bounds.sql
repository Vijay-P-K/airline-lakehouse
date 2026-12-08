-- severity: error
-- description: percentages in [0,100]; load factor cannot exceed 100% (overbooked data = broken join)
SELECT flight_date, route_key FROM ${gold}.agg_route_daily
WHERE otp_pct NOT BETWEEN 0 AND 100 OR load_factor_pct > 100 OR revenue_inr < 0
