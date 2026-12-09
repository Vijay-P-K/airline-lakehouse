# v1.0 — SkyWays Airline Lakehouse, complete

A medallion lakehouse for simulated airline data, running the same pipeline code on Databricks Free Edition, local Docker Spark, and GitHub Actions CI.

## What's inside

* **Bronze** — Auto Loader ingestion of Kafka-style flight/booking events and nightly CRM/reference files, append-only with per-file lineage (`_source_file`, `_batch_date`)
* **Silver** — YAML data-quality rules: bad rows quarantined with failed rule names, a 5% circuit breaker that leaves Silver untouched, idempotent merges (event dedupe, latest-wins flight state guarded against late stragglers, stale-snapshot protection on customers)
* **Gold** — star schema with 6 dimensions, SCD2 `dim_customer` (PII minimized to `email_sha256`/`phone_last4`), point-in-time joins, `agg_route_daily` KPIs
* **Ops** — quarantine, DQ results, checksum-guarded DDL migrations, pipeline audit
* **Three runtimes** — Databricks (bundle jobs + `runerr` notebook), local (Docker Kafka + local Delta), CI (17-test integration suite driving the same functions)
* **Orchestration** — Airflow DAGs (daily batch, freshness monitor, dataset-triggered gold refresh) on a kind/Kafka local stack

## Measured results (2026-12-09)

| Measurement | Value |
| --- | --- |
| Bronze rows (flight / booking / customers / airports) | 120 / 225 / 600 / 6 |
| Silver flight_events after dedupe + quarantine | 117 |
| Silver flights (ARRIVED / CANCELLED) | 40 (39 / 1) |
| Silver bookings (PNRs) / segments | 198 / 360 |
| Gold fact_flight / fact_booking_segment / agg_route_daily | 40 / 360 / 22 |
| Gold dim_customer after CRM upgrade snapshot | 221 rows, 20 closed SCD2 versions |
| Point-in-time join (live catalog) | booking saw tier BLUE, current view SILVER |
| Top route KPI | BOM→DXB, ₹342,458.91 revenue, 66.67% OTP |
| CI suite | 17 passed, exit 0, 402 s |

Eight failure drills were executed for real (duplicate replay, late events, SCD2 upgrades, migration tampering, circuit breaker, Auto Loader re-reads) — see `docs/failure-drills.md`.

## Full history

`v0.1` Bronze → `v0.2` Silver → `v0.3` Gold + DQ → `v0.4-cicd` CI/CD → `v0.5` streaming stack → `v0.6` full suite green → `v1.0` deliverables.
