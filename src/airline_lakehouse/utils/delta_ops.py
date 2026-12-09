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

