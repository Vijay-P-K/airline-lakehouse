-- severity: error
-- description: SCD2 invariant - validity intervals of one customer never overlap
SELECT a.customer_id, a.valid_from FROM ${gold}.dim_customer a JOIN ${gold}.dim_customer b
  ON a.customer_id = b.customer_id AND a.customer_key <> b.customer_key
 AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to
