# SkyWays Airline Lakehouse

A small airline's operational data lives in the wrong places: flight and booking events pour into Kafka logs, CRM and reference feeds arrive as nightly files, and every analyst re-joins the mess by hand with no quality control, no history when a customer changes tier, and no way to answer "what did we know at the time of booking?". This project builds the fix as a medallion lakehouse: simulated flight/booking streams and CRM snapshots land in a Unity Catalog lakehouse, Auto Loader and checkpointed streams carry them through Bronze to a DQ-gated Silver (bad rows quarantined, good rows merged idempotently, late events cannot regress flight state), a Gold star schema serves reporting with SCD2 customer history and point-in-time joins, and an ops layer keeps the audit trail. Everything runs three ways — on Databricks Free Edition (serverless, the "real" path), locally on plain Spark + Delta with Docker Kafka, and in GitHub Actions CI with a full 17-test integration suite.

## Architecture

```mermaid
flowchart LR
  subgraph sources[Simulated sources]
    K[Kafka: flight.events.v1\nbooking.events.v1]
    L[Landing files: customers\nairports, fleet, fx_rates]
  end
  subgraph bronze[bronze - raw, append-only]
    BF[flight_events / booking_events\nkafka log columns + _batch_date]
    BR[reference tables\n+ _source_file, _ingest_ts]
  end
  subgraph silver[silver - clean, DQ-gated]
    SF[flight_events\nmerge on event_id+event_date]
    FL[flights\nlatest-wins state per flight_key]
    BK[bookings / booking_segments\nper PNR, commit-marker]
    SR[customers, airports,\nfleet, fx_rates]
  end
  subgraph gold[Gold - star schema]
    DIM[6 dims incl. SCD2 dim_customer]
    FACT[fact_flight,\nfact_booking_segment]
    AGG[agg_route_daily]
  end
  OPS[ops: quarantine, dq_results,\nschema_migrations, run log]
  K --> BF --> SF --> FL
  BF --> BK
  L --> BR --> SR --> DIM
  SF --> FACT
  BK --> FACT
  FL --> FACT
  DIM --> AGG
  FACT --> AGG
  silver -.quarantine + metrics.-> OPS
```

Bronze is append-only raw. Silver parses, applies YAML data-quality rules (error rows go to `ops.quarantine` with the failed rule names; >5% rejections trip a circuit breaker that leaves Silver untouched), and merges idempotently: event streams dedupe on `event_id`, flight state uses a latest-wins merge set guarded by `last_event_ts`/`status_rank` so a late straggler can never un-land a flight, and CRM snapshots upsert with an `updated_at` condition so stale snapshots never rewrite. Gold builds the star schema; `dim_customer` is SCD2 (`valid_from`/`valid_to`/`is_current`, PII minimized to `email_sha256`/`phone_last4`). Migrations are checksum-guarded: an edited, already-applied V-file is rejected.

## Running it

**Path 1 - Databricks Free Edition (primary).** `pip wheel` the package, install in the `runerr` notebook (widgets select stage: migrate → bronze → silver → gold → dq), or run the Databricks bundle jobs (`databricks bundle deploy -t dev && databricks bundle run migrate -t dev`). GitHub Actions CD deploys the same bundle on push to main.

**Path 2 - local Delta (laptop).** `docker compose up -d` starts Kafka (KRaft, topics `flight.events.v1`/`booking.events.v1`); `tools/produce.py` publishes the landing JSONL; `AIRLINE_ENV=local python -m airline_lakehouse.pipelines.bronze_stream --source kafka` etc. run the same pipeline mains on a local Spark session with pip-installed Delta.

**Path 3 - CI (GitHub Actions).** On push: ruff, then `pytest -q` — unit tests plus the integration suite that drives simulator → bronze-shaped inputs → the *same* silver/gold functions the jobs run, on local Delta.

**Failure drills / runbook / demo.** See `docs/failure-drills.md` (eight executed drills with measured outcomes), `docs/runbook.md` (real incidents), `docs/demo-script.md` (recording storyboard).

## Measured results (2026-12-09)

| Measurement | Value |
| --- | --- |
| Bronze rows (flight / booking / customers / airports events) | 120 / 225 / 600 / 6 (customers includes re-reads; see drill 8) |
| Silver flight_events (after dedupe + quarantine) | 117 |
| Silver flights (ARRIVED / CANCELLED) | 40 (39 / 1) |
| Silver bookings (PNRs) / booking segments | 198 / 360 |
| Gold fact_flight / fact_booking_segment / agg_route_daily | 40 / 360 / 22 |
| Gold dim_customer (after 12-06 CRM upgrade snapshot) | 221 rows — 20 closed SCD2 versions, 201 current |
| Quarantined rows (flight / booking domain) | 4 (2 / 2) |
| DQ rule evaluations logged (ops.dq_results) | 87 |
| Point-in-time join (live catalog, e.g. PNR KFZ8HL, booked 2026-11-13) | tier then BLUE, now SILVER |
| CI test suite (unit + integration) | 17 passed, exit 0, 402 s |
| SCD2 upgrade drill: dim_customer versions / closed | 331 / 30 (300 customers +1 unknown) |
| Point-in-time drill (booking 2026-11-17) | tier then BLUE, now SILVER |
| Duplicate-replay drill (4 silver tables) | counts identical after replay |
| Late-straggler drill | stays ARRIVED, pax 117 |
| Circuit-breaker drill (30 rows, 10% bad) | DataQualityError, silver untouched |
| Edited-migration drill | V001 edit rejected by checksum guard |

## Limitations

* Simulation only: one airline, one country pair set, 6 airports, synthetic customers — no real-world volumes, so no performance claims.
* The Databricks path uses `availableNow` micro-batches per pipeline call, not continuous streaming; each ingest re-reads unchanged landing files (measured: 900 → 1500 bronze rows on a no-op rerun) — safe because Silver merges idempotently, but Bronze is not a dedupe layer.
* One real workspace (Free Edition); staging/prod DAB targets are config-only placeholders, so multi-environment promotion is documented but not demonstrated.
* Kafka path is verified on local Docker only; on Databricks the event path runs through the bronze-shaped DataFrame/stream tables.
* `aircraft_fleet` / `fx_rates` feeds are not landed in the Free Edition workspace (DQ runs on them with zero rows); one warn-severity violation exists (unknown aircraft ratio) by design to show warn vs error handling.
* Demo-grade secrets: the PII salt is a constant, not `dbutils.secrets`.
