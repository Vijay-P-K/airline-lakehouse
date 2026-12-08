"""Cross-pipeline DQ plumbing: quarantine sink, per-rule audit rows, circuit breaker."""
from pyspark.sql import functions as F


class DataQualityError(RuntimeError):
    """A batch violated its quarantine circuit breaker: Silver/Gold left untouched."""


def write_quarantine(settings, invalid, dataset, batch_id, record=None):
    """Append rejected rows to ${ops}.quarantine (raw record + failed rule names)."""
    record = record if record is not None else F.col('value')
    (invalid.select(F.lit(dataset).alias('dataset'), F.lit(str(batch_id)).alias('batch_id'),
                    F.current_timestamp().alias('quarantined_ts'), record.alias('record'),
                    F.col('_dq_errors').alias('dq_errors'), F.current_date().alias('quarantine_date'))
          .write.mode('append').saveAsTable(settings.table('ops', 'quarantine')))


def write_dq_results(spark, settings, pipeline, dataset, batch_id, m):
    """Persist per-rule metrics to ${ops}.dq_results (the audit trail every run appends to)."""
    rows = ([(rule, sev, failed, m['total']) for rule, (sev, failed) in m['rules'].items()]
            or [('(no rules)', 'info', 0, m['total'])])
    (spark.createDataFrame(rows, 'rule string, severity string, failed_count long, total_count long')
          .select(F.current_timestamp().alias('run_ts'), F.lit(pipeline).alias('pipeline'),
                  F.lit(dataset).alias('dataset'), F.lit(str(batch_id)).alias('batch_id'),
                  'rule', 'severity', 'failed_count', 'total_count')
          .write.mode('append').saveAsTable(settings.table('ops', 'dq_results')))
