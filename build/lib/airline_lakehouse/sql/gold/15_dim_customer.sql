-- SCD Type 2 on (loyalty_tier, country_code, is_active). Classic two-branch MERGE:
--   branch 1 (merge_key = customer_id) closes the current version / inserts brand-new customers
--   branch 2 (merge_key = NULL)        never matches => always inserts the new version of a changed customer
MERGE INTO ${gold}.dim_customer AS t
USING (
  WITH stage AS (
    SELECT customer_id, email_sha256, right(phone, 4) AS phone_last4, year(date_of_birth) AS birth_year,
           country_code, loyalty_tier, signup_date, NOT is_deleted AS is_active, updated_at
    FROM ${silver}.customers
    WHERE _updated_ts >= TIMESTAMP'${start_ts}'
  )
  SELECT s.customer_id AS merge_key, s.*, TIMESTAMP'1900-01-01 00:00:00' AS new_valid_from FROM stage s
  UNION ALL
  SELECT NULL AS merge_key, s.*, s.updated_at AS new_valid_from
  FROM stage s
  JOIN ${gold}.dim_customer c ON c.customer_id = s.customer_id AND c.is_current
  WHERE NOT (c.loyalty_tier <=> s.loyalty_tier AND c.country_code <=> s.country_code AND c.is_active <=> s.is_active)
) AS u
ON t.customer_id = u.merge_key AND t.is_current
WHEN MATCHED AND NOT (t.loyalty_tier <=> u.loyalty_tier AND t.country_code <=> u.country_code AND t.is_active <=> u.is_active)
  THEN UPDATE SET is_current = false, valid_to = u.updated_at
WHEN NOT MATCHED THEN INSERT (customer_key, customer_id, email_sha256, phone_last4, birth_year, country_code,
                              loyalty_tier, signup_date, is_active, valid_from, valid_to, is_current)
  VALUES (xxhash64(u.customer_id, cast(u.new_valid_from AS STRING)), u.customer_id, u.email_sha256, u.phone_last4,
          u.birth_year, u.country_code, u.loyalty_tier, u.signup_date, u.is_active,
          u.new_valid_from, TIMESTAMP'9999-12-31 23:59:59', true)
