m = metrics(checked, rules)                              # total, quarantined, failures per rule
write_quarantine(settings, invalid, name, run_id, record_json)
write_dq_results(spark, settings, 'silver_batch', name, run_id, m)
if 100.0 * m['quarantined'] / max(m['total'], 1) > 5.0:  # circuit breaker
    raise DataQualityError(f'{name}: too many rejected rows; Silver left untouched')
merge_upsert(spark, latest_per_key(valid), silver_tbl, keys,
             update_condition='s.updated_at > t.updated_at')   # only changed customers are rewritten