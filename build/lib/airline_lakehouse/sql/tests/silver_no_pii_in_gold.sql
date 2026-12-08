-- severity: error
-- description: guard-rail - gold.dim_customer must not carry raw e-mail addresses
SELECT customer_key FROM ${gold}.dim_customer WHERE email_sha256 LIKE '%@%'
