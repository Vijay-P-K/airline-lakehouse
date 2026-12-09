# Demo recording storyboard (5 minutes)

**Recording kit (verified 2026-12-09):** run `notebooks/demo` in your Databricks workspace — every beat is a runnable cell with its expected output in a comment, so the capture is click-through. The day-3 CRM snapshot for the live drop-files beat is pre-staged at `/Volumes/workspace/landing/artifacts/demo-staging/ingest_date=2026-12-07/` — during recording, copy it into `/Volumes/workspace/landing/raw/customers/` and run the bronze + silver stages. The SCD2/point-in-time numbers below are live in the `workspace` catalog (20 upgraded customers, `dim_customer` 221 rows), not a scratch environment.

Recording checklist: 1920x1080, terminal + browser split screen, narrate every SQL result. Each beat lists where to click and what the viewer must see. Numbers to quote are in README's results table.

| Time | Beat | Screen & action | What the viewer sees |
| --- | --- | --- | --- |
| 0:00–0:30 | Hook | Databricks Catalog Explorer: `workspace` catalog tree expanded (bronze/silver/gold/ops) | "Airline events arrive as a firehose; this lakehouse turns them into an auditable star schema in four layers." |
| 0:30–1:15 | Drop files, Auto Loader | File browser on `/Volumes/.../landing/customers`: show `ingest_date=2026-12-05` exists; drop a new `ingest_date=2026-12-06` folder; run the bronze job/notebook stage | Bronze row counts grow and the new rows carry `_batch_date = 2026-12-06`; quote the drill-7/8 numbers honestly: new files land under their own batch date; re-reads are possible at bronze and harmless at silver (300 stays 300) |
| 1:15–2:00 | Quarantine | SQL editor on `ops.quarantine`: `SELECT dataset, dq_errors, record FROM ops.quarantine LIMIT 5` then `SELECT dataset, count(*) ... GROUP BY dataset` | 4 quarantined rows (2 flight, 2 booking) with rule names like `['event_id_present']`, `['origin_iata']` and the full raw record preserved for triage |
| 2:00–2:45 | Gold KPIs | SQL: `SELECT count(*) FROM gold.fact_flight` (40), `agg_route_daily` (22 rows), plus one KPI like top route by segments from `agg_route_daily` | The 6-dim star schema and aggregate serving layer built from the DQ-gated silver |
| 2:45–3:30 | SCD2 history | SQL: the `C0000020` two-version query from the drills, then the point-in-time join for booking `79AT52` | GOLD→PLATINUM version split at 2026-12-06; the booking sees tier BLUE while today's view says SILVER — "what did we know at booking time" |
| 3:30–4:15 | Airflow graph | Airflow UI (kind port 30080): open `airline_batch_daily` Graph view, zoom to show bronze >> silver >> gold >> dq_gate chain, mention the */10 freshness monitor DAG and dataset-triggered gold refresh | Orchestration: schedule + dependencies + alerts, not manual notebook runs |
| 4:15–5:00 | CI run | GitHub Actions: the latest run on `feat/stage-c-slice` — ruff + pytest (17 passed) + wheel artifact, then the repo's tags/releases page showing v0.1→v1.0 | "Every merge is tested by the same integration suite that drives the real pipeline functions; tags mark the release history." |

Recording tips: pre-open all SQL tabs to avoid typing latency; keep the README results table visible in a second window as your narration script; end on the repo root showing LICENSE, topics and pinned repo (the hygiene items).
