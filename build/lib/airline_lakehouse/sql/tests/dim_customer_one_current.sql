-- severity: error
-- description: SCD2 invariant - exactly one current row per customer_id
SELECT customer_id, sum(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM ${gold}.dim_customer GROUP BY customer_id HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
