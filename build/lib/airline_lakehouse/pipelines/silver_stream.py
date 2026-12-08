"""Silver streaming: bronze events -> parsed, deduped, DQ-checked silver tables.

flight_events -> silver.flight_events (insert-only merge on event_id) + silver.flights
                (state upsert on flight_key, late events can never regress state)
booking_events -> silver.booking_segments (delete+replace per PNR) + silver.bookings
                (header upsert, written last as the commit marker)
"""
import argparse
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from ..config import load_settings
from ..quality.engine import apply_rules, load_rules, metrics, split_valid_invalid
from ..quality.ops import DataQualityError, write_dq_results, write_quarantine
from ..utils.delta_ops import (delete_matching, flight_state_merge_set, merge_insert_only,
                               merge_upsert)

FLIGHT_SCHEMA = ('event_id string, event_type string, event_ts string, schema_version string, '
                 'flight struct<flight_number:string, flight_date:string, origin:string, destination:string, '
                 'tail_number:string, scheduled_departure_ts:string, scheduled_arrival_ts:string>, '
                 'payload struct<gate:string, terminal:string, actual_ts:string, delay_minutes:int, '
                 'delay_code:string, pax_count:int, diverted_to:string, cancel_reason:string>')

BOOKING_SCHEMA = ('event_id string, event_type string, event_ts string, schema_version string, '
                  'booking struct<pnr:string, customer_id:string, channel:string, currency:string, '
                  'booking_ts:string, status:string, total_amount:double, pax_count:int, '
                  'segments:array<struct<segment_id:string, passenger_seq:int, flight_number:string, '
                  'flight_date:string, origin:string, destination:string, fare_class:string, '
                  'base_fare:double, taxes:double, ancillary:double>>>')

RANK = {'SCHEDULED': 10, 'DEPARTED': 50, 'ARRIVED': 90, 'CANCELLED': 100}
RANK_MAP = F.create_map(*[x for k, v in RANK.items() for x in (F.lit(k), F.lit(v))])
QUARANTINE_LIMIT_PCT = 5.0


def parse_flight_events(bronze_df):
    j = F.from_json('value', FLIGHT_SCHEMA)
    f, pl = j['flight'], j['payload']
    return bronze_df.select(
        'value', 'kafka_topic', 'kafka_partition', 'kafka_offset', '_ingest_ts',
        j['event_id'].alias('event_id'), j['event_type'].alias('event_type'),
        F.to_timestamp(j['event_ts']).alias('event_ts'), j['schema_version'].alias('schema_version'),
        f['flight_number'].alias('flight_number'), F.to_date(f['flight_date']).alias('flight_date'),
        f['origin'].alias('origin'), f['destination'].alias('destination'),
        f['tail_number'].alias('tail_number'),
        F.to_timestamp(f['scheduled_departure_ts']).alias('scheduled_departure_ts'),
        F.to_timestamp(f['scheduled_arrival_ts']).alias('scheduled_arrival_ts'),
        F.to_timestamp(pl['actual_ts']).alias('actual_ts'),
        pl['delay_minutes'].alias('delay_minutes'),
        pl['delay_code'].alias('delay_code'), pl['gate'].alias('gate'),
        pl['terminal'].alias('terminal'), pl['pax_count'].alias('pax_count'),
        pl['diverted_to'].alias('diverted_to'), pl['cancel_reason'].alias('cancel_reason'))


def parse_booking_events(bronze_df):
    j = F.from_json('value', BOOKING_SCHEMA)
    b = j['booking']
    return bronze_df.select(
        'value', 'kafka_topic', 'kafka_partition', 'kafka_offset', '_ingest_ts',
        j['event_id'].alias('event_id'), j['event_type'].alias('event_type'),
        F.to_timestamp(j['event_ts']).alias('event_ts'), j['schema_version'].alias('schema_version'),
        b['pnr'].alias('pnr'), b['customer_id'].alias('customer_id'),
        b['channel'].alias('channel'), b['currency'].alias('currency'),
        F.to_timestamp(b['booking_ts']).alias('booking_ts'),
        b['status'].alias('status'), b['total_amount'].alias('total_amount'),
        b['pax_count'].alias('pax_count'), b['segments'].alias('segments'))


def _flight_key():
    return F.concat_ws('_', 'flight_number', 'flight_date', 'origin', 'destination')


def to_silver_events(valid):
    return (valid.select(
        'event_id', 'event_type', 'event_ts', F.to_date('event_ts').alias('event_date'), 'schema_version',
        _flight_key().alias('flight_key'), 'flight_number', 'flight_date', 'origin', 'destination',
        'tail_number', 'scheduled_departure_ts', 'scheduled_arrival_ts', 'actual_ts', 'delay_minutes',
        'delay_code', 'gate', 'terminal', 'pax_count', 'diverted_to', 'cancel_reason',
        'kafka_topic', 'kafka_partition', 'kafka_offset', '_ingest_ts',
        F.current_timestamp().alias('_processed_ts'))
        .dropDuplicates(['event_id']))


def build_flight_state(events):
    ranked = events.withColumn('status_rank', RANK_MAP[F.col('event_type')])
    return ranked.groupBy('flight_key', 'flight_number', 'flight_date', 'origin', 'destination').agg(
        F.max(F.struct('status_rank', 'event_type')).getField('event_type').alias('status'),
        F.max('status_rank').alias('status_rank'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('actual_ts'))).alias('actual_departure_ts'),
        F.max(F.when(F.col('event_type') == 'ARRIVED', F.col('actual_ts'))).alias('actual_arrival_ts'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('delay_minutes'))).alias('delay_minutes_dep'),
        F.max(F.when(F.col('event_type') == 'ARRIVED', F.col('delay_minutes'))).alias('delay_minutes_arr'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('delay_code'))).alias('delay_code'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('gate'))).alias('gate'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('terminal'))).alias('terminal'),
        F.max(F.when(F.col('event_type') == 'DEPARTED', F.col('pax_count'))).alias('pax_boarded'),
        F.max(F.when(F.col('event_type') == 'DIVERTED', F.col('diverted_to'))).alias('diverted_to'),
        F.max(F.when(F.col('event_type') == 'CANCELLED', F.col('cancel_reason'))).alias('cancel_reason'),
        F.max('tail_number').alias('tail_number'),
        F.max('scheduled_departure_ts').alias('scheduled_departure_ts'),
        F.max('scheduled_arrival_ts').alias('scheduled_arrival_ts'),
        F.max('event_ts').alias('last_event_ts'),
        F.max_by('event_id', 'event_ts').alias('last_event_id'),
        F.current_timestamp().alias('_updated_ts'))


def to_bookings(latest):
    return latest.select(
        'pnr', 'customer_id', 'channel', 'currency', 'booking_ts', 'status',
        F.col('total_amount').cast('decimal(14,2)').alias('total_amount'), 'pax_count',
        F.size('segments').alias('segment_count'), F.col('event_type').alias('last_event_type'),
        F.col('event_ts').alias('last_event_ts'), F.col('event_id').alias('last_event_id'),
        F.current_timestamp().alias('_updated_ts'))


def to_segments(latest):
    return (latest.select(
        'pnr', 'customer_id', 'channel', 'currency', 'booking_ts',
        F.col('status').alias('booking_status'), F.col('event_ts').alias('last_event_ts'),
        F.explode('segments').alias('s'))
        .select(
        'pnr', 'customer_id', 'channel', 'currency', 'booking_ts', 'booking_status', 'last_event_ts',
        F.col('s.segment_id').alias('segment_id'), F.col('s.passenger_seq').alias('passenger_seq'),
        F.col('s.flight_number').alias('flight_number'), F.col('s.flight_date').alias('flight_date'),
        F.col('s.origin').alias('origin'), F.col('s.destination').alias('destination'),
        F.col('s.fare_class').alias('fare_class'),
        F.col('s.base_fare').cast('decimal(12,2)').alias('base_fare'),
        F.col('s.taxes').cast('decimal(12,2)').alias('taxes'),
        F.col('s.ancillary').cast('decimal(12,2)').alias('ancillary'))
        .select('*', _flight_key().alias('flight_key'), F.current_timestamp().alias('_updated_ts')))


def _circuit_breaker(dataset, m):
    if 100.0 * m['quarantined'] / max(m['total'], 1) > QUARANTINE_LIMIT_PCT:
        raise DataQualityError(f'{dataset}: too many rejected rows; Silver left untouched')


def process_flight_batch(settings, batch_df, batch_id):
    spark = batch_df.sparkSession
    rules = load_rules('flight_events')
    checked = apply_rules(parse_flight_events(batch_df), rules).cache()
    try:
        valid, invalid = split_valid_invalid(checked)
        m = metrics(checked, rules)
        write_quarantine(settings, invalid, 'flight_events', batch_id)
        write_dq_results(spark, settings, 'silver_stream', 'flight_events', batch_id, m)
        _circuit_breaker('flight_events', m)
        events = to_silver_events(valid)
        merge_insert_only(spark, events, settings.table('silver', 'flight_events'), ['event_id', 'event_date'])
        merge_upsert(spark, build_flight_state(events), settings.table('silver', 'flights'),
                     ['flight_key'], update_set=flight_state_merge_set())
        return m
    finally:
        checked.unpersist()


def _apply_bookings(spark, settings, valid):
    bookings_tbl = settings.table('silver', 'bookings')
    segments_tbl = settings.table('silver', 'booking_segments')
    w = Window.partitionBy('pnr').orderBy(F.col('event_ts').desc(), F.col('event_id').desc())
    latest = valid.withColumn('rn', F.row_number().over(w)).where(F.col('rn') == 1).drop('rn')
    existing = spark.table(bookings_tbl).select('pnr', F.col('last_event_ts').alias('_old_ts'))
    to_apply = (latest.join(existing, 'pnr', 'left')
                .where(F.col('_old_ts').isNull() | (F.col('event_ts') > F.col('_old_ts')))
                .drop('_old_ts'))                      # ignore stale events already applied
    delete_matching(spark, to_apply.select('pnr'), segments_tbl, ['pnr'])          # 1. remove old segments
    to_segments(to_apply).write.format('delta').mode('append').saveAsTable(segments_tbl)  # 2. write new ones
    merge_upsert(spark, to_bookings(to_apply), bookings_tbl, ['pnr'],
                 update_condition='s.last_event_ts > t.last_event_ts')            # 3. header LAST = commit marker


def process_booking_batch(settings, batch_df, batch_id):
    spark = batch_df.sparkSession
    rules = load_rules('booking_events')
    checked = apply_rules(parse_booking_events(batch_df), rules).cache()
    try:
        valid, invalid = split_valid_invalid(checked)
        m = metrics(checked, rules)
        write_quarantine(settings, invalid, 'booking_events', batch_id)
        write_dq_results(spark, settings, 'silver_stream', 'booking_events', batch_id, m)
        _circuit_breaker('booking_events', m)
        _apply_bookings(spark, settings, valid)
        return m
    finally:
        checked.unpersist()


def _trigger(trigger):
    return {'availableNow': True} if trigger == 'availableNow' else {'processingTime': trigger}


def run(spark, settings, topics=('flight', 'booking'), trigger='availableNow', run_id=None):
    run_id = run_id or uuid.uuid4().hex
    handlers = {'flight': process_flight_batch, 'booking': process_booking_batch}
    for domain in topics:
        fn = handlers[domain]
        (spark.readStream.table(settings.table('bronze', f'{domain}_events'))
             .writeStream
             .option('checkpointLocation', settings.checkpoint(f'silver/{domain}'))
             .foreachBatch(lambda df, bid, fn=fn: fn(settings, df, f'{run_id}:{bid}'))
             .trigger(**_trigger(trigger))
             .start()
             .awaitTermination())
        print(f'silver_stream: {domain} drained')


def main(argv=None):
    p = argparse.ArgumentParser(prog='silver_stream')
    p.add_argument('--env')
    p.add_argument('--topics', default='flight,booking')
    p.add_argument('--trigger', default='availableNow')
    a = p.parse_args(argv)
    run(SparkSession.builder.getOrCreate(), load_settings(a.env),
        [t.strip() for t in a.topics.split(',') if t.strip()], a.trigger)
