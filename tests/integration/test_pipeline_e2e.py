"""End-to-end on local Delta: simulator -> Bronze-shaped input -> Silver -> Gold -> SQL DQ gate.
Exercises the *same* functions the Databricks jobs run (only the Kafka/Auto Loader readers are swapped for DataFrames/files)."""
import json
import random
from datetime import date, datetime
from pathlib import Path

import pytest
from conftest import bronze_df

from airline_lakehouse.pipelines import bronze_batch, dq_checks, gold, silver_batch
from airline_lakehouse.pipelines.silver_stream import process_booking_batch, process_flight_batch
from airline_lakehouse.schemas.batch_sources import SOURCES
from airline_sim.chaos import ChaosConfig, to_messages
from airline_sim.flights import build_schedule, simulate_flight
from airline_sim.generate import generate
from airline_sim.reference import write_reference_landing

pytestmark = [pytest.mark.spark, pytest.mark.integration]
DAY = date(2026, 12, 5)


def _count(spark, settings, layer, name):
    return spark.table(settings.table(layer, name)).count()


def _ingest_reference(spark, settings, as_of, n=300):
    write_reference_landing(Path(settings.landing), as_of, n)
    for src in SOURCES.values():
        bronze_batch.ingest(spark, settings, src)
    for src in SOURCES.values():
        silver_batch.process_source(spark, settings, src, as_of.isoformat(), f"it-{as_of}")


def _gold(spark, settings, stages=("dims", "facts", "aggs")):
    params = gold.build_params(settings, datetime(1970, 1, 1), date(2026, 12, 31))
    for s in stages:
        gold.run_stage(spark, s, params)


@pytest.fixture(scope="module")
def streamed(spark, settings, migrated):
    """Silver streaming logic on a chaotic batch of events (dupes, malformed, invalid, out-of-order)."""
    gen = generate(DAY, 1, n_customers=300, seed=11, scale=0.05)
    rng = random.Random(9)
    fl = [v for _, v in to_messages(gen.flight_events, rng, ChaosConfig(duplicate=0.03, malformed=0.01, invalid=0.01))]
    bk = [v for _, v in to_messages(gen.booking_events, rng, ChaosConfig(duplicate=0.03, malformed=0.01, invalid=0.01))]
    m_f = process_flight_batch(settings, bronze_df(spark, fl), 0)
    m_b = process_booking_batch(settings, bronze_df(spark, bk, "booking.events.v1"), 0)
    return gen, fl, bk, m_f, m_b


def test_silver_streaming_quarantines_bad_rows_and_dedupes(spark, settings, streamed):
    gen, fl, _, m_f, m_b = streamed
    assert m_f["quarantined"] > 0 and m_b["quarantined"] > 0
    assert _count(spark, settings, "ops", "quarantine") >= m_f["quarantined"] + m_b["quarantined"]
    ev = spark.table(settings.table("silver", "flight_events"))
    assert ev.count() == ev.select("event_id").distinct().count()                     # no duplicates survive
    assert _count(spark, settings, "silver", "flights") <= gen.n_flights


def test_replaying_the_same_batch_is_idempotent(spark, settings, streamed):
    _, fl, bk, _, _ = streamed
    before = {t: _count(spark, settings, "silver", t) for t in ("flight_events", "flights", "bookings", "booking_segments")}
    process_flight_batch(settings, bronze_df(spark, fl), 1)
    process_booking_batch(settings, bronze_df(spark, bk, "booking.events.v1"), 1)
    after = {t: _count(spark, settings, "silver", t) for t in before}
    assert before == after


def test_late_event_cannot_regress_flight_state(spark, settings, migrated):
    f = build_schedule(date(2026, 12, 20), 1)[0]
    events, outcome = simulate_flight(f, random.Random(21))
    assert outcome.status == "ARRIVED"
    arrived = [e for e in events if e["event_type"] == "ARRIVED"]
    earlier = [e for e in events if e["event_type"] != "ARRIVED"]
    process_flight_batch(settings, bronze_df(spark, [json.dumps(e) for e in arrived]), 100)    # terminal event first
    process_flight_batch(settings, bronze_df(spark, [json.dumps(e) for e in earlier]), 101)    # stragglers afterwards
    row = spark.table(settings.table("silver", "flights")).where(f"flight_key = '{f.flight_key}'").first()
    assert row["status"] == "ARRIVED" and row["actual_departure_ts"] is not None and row["pax_boarded"] == outcome.pax


def test_gold_star_schema_and_dq_gate(spark, settings, streamed):
    _ingest_reference(spark, settings, DAY)
    _gold(spark, settings)
    g = lambda t: _count(spark, settings, "gold", t)                                           # noqa: E731
    assert g("fact_flight") == _count(spark, settings, "silver", "flights")
    assert g("fact_booking_segment") == _count(spark, settings, "silver", "booking_segments")
    assert g("dim_date") > 5000 and g("agg_route_daily") > 0
    results = dq_checks.run_checks(spark, settings, "it")
    blocking = [r for r in results if r["severity"] == "error" and r["violations"]]
    assert not blocking, blocking


def test_gold_rerun_is_idempotent(spark, settings, streamed):
    snap = lambda: (_count(spark, settings, "gold", "fact_flight"), _count(spark, settings, "gold", "fact_booking_segment"),   # noqa: E731
                    _count(spark, settings, "gold", "agg_route_daily"), _count(spark, settings, "gold", "dim_customer"))
    _gold(spark, settings)
    first = snap()
    _gold(spark, settings)
    assert snap() == first


def test_scd2_customer_history_and_point_in_time_join(spark, settings, streamed):
    before_versions = _count(spark, settings, "gold", "dim_customer")
    _ingest_reference(spark, settings, date(2026, 12, 6))      # later CRM snapshot: some customers got a tier upgrade
    _gold(spark, settings, ("dims", "facts"))
    dim = spark.table(settings.table("gold", "dim_customer")).where("customer_key <> -1")
    assert dim.count() > before_versions, "tier upgrades must create new SCD2 versions"
    assert dim.where("NOT is_current").count() > 0
    assert dim.where("is_current").select("customer_id").distinct().count() == dim.where("is_current").count()
    res = dq_checks.run_checks(spark, settings, "it2")
    assert not [r for r in res if r["check"].startswith("dim_customer") and r["violations"]]
    assert "email" not in " ".join(dim.columns).replace("email_sha256", "")


def test_pipeline_audit_trail(spark, settings, streamed):
    assert _count(spark, settings, "ops", "dq_results") > 0
    migs = {r["version"] for r in spark.table(settings.table("ops", "schema_migrations")).collect()}
    assert {"V001", "V002", "V003", "V004"} <= migs
