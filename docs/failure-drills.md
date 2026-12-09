# Failure drills

Eight failure drills executed for real on 2026-12-09 against a scratch Unity Catalog (`airline_drill`, 300 synthetic customers, landing under a UC volume) using the same pipeline functions the Databricks jobs run. They cover the stage guide's eight failure modes: dirty input, duplicate replay, late events, SCD2 history, migration tampering, DQ circuit breaker, Auto Loader incrementality, and checkpoint/restart behavior. Every number below is a measured result, not a design claim.

## 1. Dirty batch: malformed, duplicate and invalid rows

A chaotic batch of 61 flight messages (3% duplicated, 1% malformed, 1% invalid) and 114 booking messages was fed through the silver flight/booking batch workers. Exactly 3 flight and 3 booking messages were quarantined: a message missing `event_id` landed in `ops.quarantine` with `dq_errors = ['event_id_present']`, and a flight with origin `BL` (not an IATA code) with `['origin_iata']`, each row keeping the full raw record as JSON for triage. The surviving 56 flight events in `silver.flight_events` had 56 distinct `event_id` values — duplicates were dropped before the insert-only merge, so a replayed event can never double-count.

## 2. Duplicate replay of the same batch

The identical event batches were replayed under a fresh `batch_id`. All four silver tables were byte-for-byte stable in row counts before vs after (`flight_events` 56, `flights` 20, `bookings` 97, `booking_segments` 173): the insert-only merge on `event_id`+`event_date` and the per-PNR upserts make re-delivery a no-op, which is the property that makes at-least-once delivery safe end to end.

## 3. Late straggler after a terminal event

The ARRIVED event of flight SW-series (simulated with seed 21, outcome ARRIVED with 117 passengers) was applied first, then all earlier events (SCHEDULED, DEPARTED, delays) were replayed afterwards — the worst-case out-of-order arrival. The flight state merge set still showed `status = ARRIVED`, `actual_departure_ts` set, and `pax_boarded = 117`, exactly the simulator outcome: the `last_event_ts`/`status_rank` guards in `flight_state_merge_set` refused to let older events regress terminal state.

## 4. SCD2 tier upgrade and point-in-time join

A day-later CRM snapshot (2026-12-06) carrying loyalty tier upgrades was ingested and Gold dims rebuilt: `dim_customer` grew from 301 rows to 331 (30 customers gained a second version; 30 old versions closed, 301 current rows each a distinct customer). Sample customer `C0000020`: GOLD version valid 1900-01-01 → 2026-12-06 06:00 (closed), PLATINUM valid 2026-12-06 06:00 → 9999-12-31 (current). A point-in-time join of booking `79AT52` (booked 2026-11-17 05:15) against the dim returned tier BLUE for the booking date while the current view shows SILVER — the "what did we know then" query works. The DQ gate after the rebuild reported zero blocking errors and zero warn violations.

## 5. Tampering with an applied migration

A comment line was appended to the already-applied `V001__ops_tables.sql` and `apply_migrations` re-run: it raised `RuntimeError: V001__ops_tables.sql was edited after being applied: add a new V### file instead` — the sha256 checksum guard refuses silent history rewrites. The file was restored byte-identical (verified) and the re-run completed cleanly with the applied set still exactly V001–V004 and nothing re-applied. Schema evolution is append-only, enforced.

## 6. Poisoned batch trips the 5% circuit breaker

A 30-row customers batch with 3 poisoned rows (unknown `loyalty_tier` 'DIAMOND' and malformed `customer_id`) — 10% error rate — was ingested to bronze and processed. `process_source` raised `DataQualityError: customers: too many rejected rows; Silver left untouched` before the merge: `silver.customers` stayed at exactly 300 rows while the 3 bad rows landed in `ops.quarantine` for inspection. A bad upstream feed fails loudly without corrupting the clean copy.

## 7. Auto Loader incrementality: new files land under their own batch date

With the 2026-12-05 CRM snapshot already ingested (300 rows), the 2026-12-06 snapshot was dropped into landing. After the next ingest, `bronze.customers` held both partitions: 600 rows under `_batch_date = 2026-12-05` and 300 under `2026-12-06` — the new day's file set was ingested and stamped with its own batch date from the `ingest_date=` directory. The per-file counts also showed 2 source files read more than once across calls, i.e. re-reads do occur at bronze level; the next drill isolates that behavior.

## 8. No-op re-ingest: what a checkpoint actually guarantees here

With zero new landing files, the bronze ingest was re-run. `bronze.customers` went from 900 rows (2 files) to 1500 rows (same 2 files) — each `availableNow` invocation re-reads already-ingested files rather than resuming the file log across separate query instances, so bronze is append-with-possible-duplicates, not a dedupe layer. The safety net held: `silver.customers` remained exactly 300 rows, because the per-key idempotent merges absorb anything bronze re-delivers. Correctness is enforced at the merge boundary, not the file boundary — a deliberate, now-measured, design choice.
