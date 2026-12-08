-- severity: error
-- description: no negative amounts; INR conversion present for every non-cancelled segment
SELECT segment_id FROM ${gold}.fact_booking_segment
WHERE gross_amount_local < 0 OR (NOT is_cancelled AND gross_amount_inr IS NULL)
