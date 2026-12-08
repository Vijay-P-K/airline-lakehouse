CREATE TABLE IF NOT EXISTS ${ops}.quarantine (
  dataset STRING NOT NULL, batch_id STRING, quarantined_ts TIMESTAMP,
  record STRING, dq_errors ARRAY<STRING>, quarantine_date DATE
) USING DELTA PARTITIONED BY (quarantine_date);

CREATE TABLE IF NOT EXISTS ${ops}.dq_results (
  run_ts TIMESTAMP, pipeline STRING, dataset STRING, batch_id STRING,
  rule STRING, severity STRING, failed_count BIGINT, total_count BIGINT
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${ops}.pipeline_run_log (
  run_id STRING, pipeline STRING, env STRING, status STRING,
  started_ts TIMESTAMP, ended_ts TIMESTAMP, duration_s DOUBLE, details STRING
) USING DELTA;

-- check