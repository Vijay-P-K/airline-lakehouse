-- severity: error
-- description: fact_booking_segment grain is one row per segment_id
SELECT segment_id FROM ${gold}.fact_booking_segment GROUP BY segment_id HAVING count(*) > 1
