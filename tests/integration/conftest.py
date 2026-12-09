"""Bronze-shaped input builder for the e2e tests.

silver_stream normally consumes bronze.{flight,booking}_events written by Auto Loader/Kafka;
to_messages-style raw JSON lines get dressed here in exactly that log shape so the *same*
process_*_batch functions run unchanged.
"""
from datetime import datetime, timezone

# The bronze Kafka-log columns the silver parsers select; mirrors bronze_stream's to_bronze shape.
BRONZE_LOG = ('kafka_topic string, kafka_partition int, kafka_offset long, kafka_ts timestamp, '
              'kafka_key string, value string, _ingest_ts timestamp, _ingest_date date, _run_id string')


def bronze_df(spark, values, topic='flight.events.v1'):
    """Wrap raw JSON lines in the bronze event-log schema (one row per Kafka message)."""
    ts = datetime(2026, 12, 5, 6, 0, 0, tzinfo=timezone.utc).replace(tzinfo=None)
    rows = [(topic, 0, i, ts, None, v, ts, ts.date(), 'it') for i, v in enumerate(values)]
    return spark.createDataFrame(rows, BRONZE_LOG)
