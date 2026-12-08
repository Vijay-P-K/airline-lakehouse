INSERT OVERWRITE ${gold}.dim_date
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS full_date, year(d) AS year, quarter(d) AS quarter,
  month(d) AS month, date_format(d, 'MMMM') AS month_name, weekofyear(d) AS week_of_year, dayofmonth(d) AS day_of_month,
  dayofweek(d) AS day_of_week, date_format(d, 'EEEE') AS day_name, dayofweek(d) IN (1, 7) AS is_weekend,
  CASE WHEN month(d) >= 4 THEN year(d) + 1 ELSE year(d) END AS fiscal_year,  -- Indian FY: Apr-Mar
  ((month(d) + 8) % 12) DIV 3 + 1 AS fiscal_quarter
FROM (SELECT explode(sequence(DATE'2020-01-01', DATE'2035-12-31', INTERVAL 1 DAY)) AS d)
