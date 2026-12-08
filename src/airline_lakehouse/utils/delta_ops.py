"""Idempotent Delta merge helpers (dedupe-on-write / upsert / replace-by-key)."""
from delta.tables import DeltaTable


def _on(keys):
    return ' AND '.join(f't.{k} = s.{k}' for k in keys)


def merge_insert_only(spark, src, target, keys):          # dedupe on write: replays are harmless
    DeltaTable.forName(spark, target).alias('t').merge(src.alias('s'), _on(keys)).whenNotMatchedInsertAll().execute()


def merge_upsert(spark, src, target, keys, update_set=None, update_condition=None):
    m = DeltaTable.forName(spark, target).alias('t').merge(src.alias('s'), _on(keys))
    m = (m.whenMatchedUpdate(condition=update_condition, set=update_set) if update_set
         else m.whenMatchedUpdateAll(condition=update_condition))
    m.whenNotMatchedInsertAll().execute()


def delete_matching(spark, keys_df, target, keys):
    DeltaTable.forName(spark, target).alias('t').merge(keys_df.distinct().alias('s'), _on(keys)).whenMatchedDelete().execute()


# Columns of silver.flights that follow the newest event; late stragglers must never regress them.
LATEST_WINS = ['tail_number', 'scheduled_departure_ts', 'scheduled_arrival_ts', 'actual_departure_ts',
               'actual_arrival_ts', 'delay_minutes_dep', 'delay_minutes_arr', 'delay_code', 'gate',
               'terminal', 'pax_boarded', 'diverted_to', 'cancel_reason', 'last_event_id']


def flight_state_merge_set():
    s = {c: f'CASE WHEN s.{c} IS NOT NULL AND s.last_event_ts >= t.last_event_ts THEN s.{c} ELSE COALESCE(t.{c}, s.{c}) END'
         for c in LATEST_WINS}
    s['status'] = 'CASE WHEN s.status_rank >= t.status_rank THEN s.status ELSE t.status END'
    s['status_rank'] = 'GREATEST(s.status_rank, t.status_rank)'
    s['last_event_ts'] = 'GREATEST(s.last_event_ts, t.last_event_ts)'
    return s

def process_flight_batch(settings, batch_df, batch_id):
    spark, rules = batch_df.sparkSession, load_rules('flight_events')
    checked = apply_rules(parse_flight_events(batch_df), rules).cache()
    try:
        valid, invalid = split_valid_invalid(checked)
        events = to_silver_events(valid)                              # select columns, dropDuplicates(['event_id'])
        merge_insert_only(spark, events, settings.table('silver', 'flight_events'), ['event_id', 'event_date'])
        merge_upsert(spark, build_flight_state(events), settings.table('silver', 'flights'),
                     ['flight_key'], update_set=flight_state_merge_set())
        write_quarantine(settings, invalid, 'flight_events', batch_id)      # raw value + failed rule names
    finally:
        checked.unpersist()

q = (spark.readStream.table(settings.table('bronze', 'flight_events')).writeStream
     .option('checkpointLocation', settings.checkpoint('silver/flight'))
     .foreachBatch(lambda df, bid: process_flight_batch(settings, df, bid))
     .trigger(availableNow=True).start())

q.awaitTermination()

latest = latest_per_pnr(valid)                                      # your Step 14 window function
existing = spark.table(bookings_tbl).select('pnr', F.col('last_event_ts').alias('_old_ts'))
to_apply = (latest.join(existing, 'pnr', 'left')
            .where(F.col('_old_ts').isNull() | (F.col('event_ts') > F.col('_old_ts'))).drop('_old_ts'))   # ignore stale events

delete_matching(spark, to_apply.select('pnr').distinct(), segments_tbl, ['pnr'])        # 1. remove old segments
to_segments(to_apply).write.format('delta').mode('append').saveAsTable(segments_tbl)    # 2. write new segments
merge_upsert(spark, to_bookings(to_apply), bookings_tbl, ['pnr'],
             update_condition='s.last_event_ts > t.last_event_ts')                      # 3. header LAST = commit marker
