-- severity: warn
-- description: segments sold on flights not (yet) in fact_flight (schedule feed lag)
SELECT s.segment_id FROM ${gold}.fact_booking_segment s
LEFT JOIN ${gold}.fact_flight f ON f.flight_key = s.flight_key
WHERE f.flight_key IS NULL AND s.flight_date <= current_date()
