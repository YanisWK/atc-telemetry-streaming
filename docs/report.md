# Real-Time Flight Telemetry Streaming for Air Traffic Control: A Zero-Cost, Idempotent Pipeline with Kafka and Spark Structured Streaming

*Master's project report — Streaming Data Processing, Université Paris-Cité. Draft.*

---

## Abstract

Air traffic controllers must notice within seconds when an aircraft squawks an emergency code (7500 unlawful
interference, 7600 radio failure, 7700 general emergency) or loses altitude abruptly. We present an end-to-end
streaming pipeline that ingests onboard telemetry (position, altitude, ground speed, vertical rate, squawk), validates
it, routes malformed records to a dead-letter queue (DLQ), computes per-aircraft event-time windows under a
watermark, raises alerts, and serves them on a live dashboard. The system costs nothing to run: it relies
only on open-source components (Apache Kafka in KRaft mode, Spark Structured Streaming, PostgreSQL/TimescaleDB,
Streamlit), runs locally with Docker Compose or inside a free Google Colab VM, and needs no paid API. Its
default data source is a deterministic simulator with controlled fault injection; an optional
key-free OpenSky source is available. In the reference run `run1-bad5a0`:

- all 3,601 unique positions were stored exactly once, including 79 injected duplicates;
- all 16 invalid messages reached the DLQ, with a correct reason for each of the 7 variants;
- the single event arriving 10 minutes late was flagged and kept out of every window;
- 35 alert emissions were consolidated into 8 alerts;
- a full replay with a fresh checkpoint left every database table unchanged (`idempotent: true`).

The observed ingest-to-database latency was p50 = 10,559.3 ms, p95 = 16,752.8 ms and p99 = 21,130.7 ms.

## 1. Problem Statement

### 1.1 Context

Aircraft broadcast state vectors (ADS-B) roughly once per second. A controller-facing system must turn this stream
into decisions: *which aircraft is in trouble, now?* The data has the usual streaming problems:

- **duplicates**: retransmissions and replays;
- **disorder and lateness**: network delays, buffered uplinks;
- **corrupt or invalid records**: truncated payloads, wrong types, out-of-range values;
- **reprocessing**: crashes, restarts, deliberate backfills.

### 1.2 Requirements

| ID | Requirement |
|---|---|
| R1 | Detect emergency squawks (7500/7600/7700) and abrupt altitude changes per aircraft, in event time. |
| R2 | Never let an invalid record stop the stream; keep it, with a diagnosable reason. |
| R3 | Handle duplicates and late events with explicit, documented semantics. |
| R4 | Produce identical stored results if any part of the pipeline runs twice. |
| R5 | Zero cost: open-source software, local or free-tier execution, no paid or keyed API, no hard-coded secrets. |
| R6 | Be reproducible end to end from a single notebook. |

### 1.3 Contributions

1. A reference architecture that separates a stateless validation/storage query from a stateful windowing/alerting
   query, each with its own checkpoint.
2. A **replay-stable lateness rule**: lateness is measured from attributes stored in Kafka (broker
   `LogAppendTime` minus event time) rather than from arrival order. Together with duplicate-insensitive
   aggregates, this makes reprocessing deterministic.
3. Idempotent sinks for every PostgreSQL table, with a clear separation from the at-least-once Kafka egress topics.
4. A self-validating experimental harness: a fault-injection manifest serves as ground truth for automated checks
   and for an idempotence experiment.

## 2. System Architecture

```
producer (simulator | replay | OpenSky) ──► Kafka atc.telemetry.raw (6 partitions, key = icao24, LogAppendTime)
                                                     │
                       ┌─────────────────────────────┴─────────────────────────────┐
                       ▼                                                           ▼
          Query A: positions_dlq (stateless)                  Query B: metrics_alerts (stateful)
          parse + validate (first failing rule)               valid ∧ ¬is_late → watermark → 1-min tumbling
            ├─ valid   → aircraft_positions (DO NOTHING)        windows per icao24 (update mode)
            └─ invalid → atc.telemetry.dlq + dlq_messages        ├─ flight_metrics_1m (upsert)
                                                                 └─ alerts (upsert) + atc.alerts
                       └──────────────► PostgreSQL / TimescaleDB ◄────────────────┘
                                                │
                              Streamlit dashboard · validation script · notebook
```

### 2.1 Ingestion: Kafka in KRaft mode

Kafka 3.8 runs without ZooKeeper (KRaft, combined broker/controller). Three topics are used:

| Topic | Partitions | Key | Purpose |
|---|---|---|---|
| `atc.telemetry.raw` | 6 | `icao24` | raw telemetry. Keying by aircraft keeps each aircraft's messages ordered within one partition. |
| `atc.telemetry.dlq` | 1 | original key | invalid records in an envelope (`error_reason`, source partition/offset, raw value) |
| `atc.alerts` | 3 | `icao24` | alert notifications for downstream consumers |

The raw topic uses `message.timestamp.type=LogAppendTime`. The broker stamps each record on append, so the
ingestion timestamp does not depend on the producer's clock and is persisted with the record. The producer is
idempotent (`enable.idempotence=true`, `acks=all`), which removes duplicates caused by network retries. Duplicates
created deliberately at the application level remain, by design of the experiment.

### 2.2 Message schema

Messages are JSON, validated against a versioned JSON Schema (`schemas/telemetry_v1.schema.json`). The key fields are:

- `event_id`: a UUIDv5 of `icao24:event_time_ms`, i.e. a deterministic deduplication key;
- `icao24`: the transponder address, also the partition key;
- `event_time_ms`: the event time;
- the physical quantities: position, altitude, speed, heading, vertical rate;
- `squawk`: four octal digits;
- `schema_version`: used to evolve the schema.

### 2.3 Processing: Spark Structured Streaming

Two queries read the raw topic independently.

**Query A — `positions_dlq` (stateless).** `from_json` (PERMISSIVE) is followed by an ordered list of validation
rules. The first failing rule yields `error_reason`:

| Order | Rule |
|---|---|
| 1 | `EMPTY_PAYLOAD` |
| 2 | `MALFORMED_JSON` |
| 3 | `UNSUPPORTED_SCHEMA_VERSION` |
| 4 | `MISSING_OR_INVALID_TYPE:<field>` |
| 5 | `INVALID_EVENT_ID` |
| 6 | `INVALID_ICAO24` |
| 7 | `INVALID_SQUAWK` |
| 8 | `OUT_OF_RANGE:<field>` |
| 9 | `KEY_MISMATCH` |
| 10 | `EVENT_TIME_IN_FUTURE` |

Inside `foreachBatch`, valid rows are written to `aircraft_positions` with `INSERT … ON CONFLICT DO NOTHING`
on `(event_id, event_time)`. Invalid rows go both to the DLQ topic and to `dlq_messages`, keyed by their
source `(topic, partition, offset)`.

**Query B — `metrics_alerts` (stateful).** Valid rows whose lateness exceeds the allowed bound are discarded first;
the remaining rows get `withWatermark(event_time, allowed_lateness)`. They are then grouped into 1-minute tumbling
windows per `icao24`. Every aggregate is **duplicate-insensitive**: `min`/`max` of altitude, `max |vertical_rate|`,
`max` of ground speed, `collect_set` of emergency squawks, and `approx_count_distinct(event_id)`. The output mode
is *update*. In each micro-batch, `foreachBatch`:

1. upserts the windows into `flight_metrics_1m`;
2. derives the alerts: one per (aircraft, type, window), with `alert_id = sha256(icao24 | type | window_start)`;
3. upserts them into `alerts`, without overwriting `first_detected_at` or `acknowledged`;
4. publishes them to `atc.alerts`.

Alert rules:

| Type | Condition on a window | Severity |
|---|---|---|
| `SQUAWK_7500` | at least one message with squawk 7500 | CRITICAL |
| `SQUAWK_7700` | at least one message with squawk 7700 | CRITICAL |
| `SQUAWK_7600` | at least one message with squawk 7600 | HIGH |
| `ALTITUDE_EXCURSION` | `max_alt − min_alt ≥ 3000 ft` **or** `max |vertical_rate| ≥ 6000 ft/min` | HIGH |

### 2.4 Storage and serving

PostgreSQL stores the following tables (with TimescaleDB, positions and windows become hypertables with retention policies):

| Table | Content |
|---|---|
| `aircraft_positions` | stored positions |
| `flight_metrics_1m` | per-aircraft 1-minute windows |
| `alerts` | consolidated alerts |
| `dlq_messages` | queryable copy of the DLQ |
| `batch_audit` | one row per micro-batch and run |
| `query_progress` | progress fed by a `StreamingQueryListener`: rows, trigger time, **watermark**, rows dropped by the watermark, state size |

The view `v_flight_metrics_status` exposes `is_final = (window_end ≤ current watermark)`. A Streamlit dashboard
polls the database. It shows a red/orange alert banner, a map, KPIs, an acknowledgement action, the DLQ and the
pipeline health. Its reference time is the latest event time received, so replays of old data remain readable.

### 2.5 Design alternatives considered

| Choice | Alternatives rejected and why |
|---|---|
| Spark micro-batch | **Apache Flink**: lower latency, but heavier operationally and a less mature Python API. **Spark continuous processing**: experimental, no aggregations. |
| `foreachBatch` upserts | **Spark JDBC sink**: no upsert, hence no idempotency. **Kafka transactional exactly-once**: not offered by Spark's Kafka sink. |
| PostgreSQL / TimescaleDB | **MongoDB**: SQL views and time predicates are more natural in PostgreSQL. **InfluxDB**: awkward with keyed upserts and acknowledgeable alerts. |
| JSON Schema with a version field | **Avro + Schema Registry**: the natural next step, at the cost of an extra service. |

## 3. Data Quality, Schema Validation and Late-Event Semantics

### 3.1 Fault injection with ground truth

The producer wraps the simulator with an injector. Every injection is logged to a JSONL manifest that serves as
ground truth:

- **Duplicates (~2 %).** A byte-identical resend, delayed by 0–3 s.
- **Invalid records (~0.5 %).** Seven variants are rotated: truncated JSON, missing `lat`, `lat` out of range,
  non-octal squawk, invalid `icao24`, altitude as text, unknown schema version.
- **One late event.** It reuses the identity of a real aircraft, with `event_time` moved back 10 minutes, and is
  emitted "now".
- **Scenario anomalies.** At t+20 s 7700, at t+35 s a rapid descent at −8,000 ft/min, at t+60 s 7600, at t+90 s 7500.
  Random anomalies can also occur.

### 3.2 Lateness: a replay-stable definition

A record is *late* when `kafka_ts − event_time > allowed_lateness`, where `kafka_ts` is the broker's
`LogAppendTime`. Late records are:

- **stored** in `aircraft_positions` with `is_late = true`, so they remain auditable and can be backfilled in batch;
- **excluded** from Query B *before* the watermark.

The watermark uses the same bound. It limits state size and decides when a window becomes final.

The usual alternative relies only on the watermark to drop late data. Its outcome depends on arrival order and
micro-batch boundaries: in a fresh replay, the first micro-batch has no watermark yet and would include the late
record. Our rule depends only on values persisted in Kafka, so live processing and any replay give the same verdict.

### 3.3 When is a result final?

| Output | Final when | Why |
|---|---|---|
| Positions | at insert | rows are immutable |
| Windows | `window_end ≤ watermark` | the watermark guarantees no further update |
| Alerts | as soon as they are emitted | every aggregate is monotone: min/max can only widen and sets can only grow, so a provisional alert can never be invalidated |

Because alerts are final from their first emission, they can be raised early, which is what a controller needs.

## 4. Experimental Setup and Colab Reproducibility

### 4.1 Environment

The reference run executed the notebook `notebooks/atc_pipeline_colab.ipynb` in Google Colab, in *embedded* mode.
The notebook installs Java 17, Kafka 3.8.1 (KRaft) and PostgreSQL inside the VM (TimescaleDB is not packaged there;
the DDL falls back to plain tables). Spark 3.5.3 runs in `local[*]` mode. Every cell is idempotent.

Secrets are never written in the notebook. The PostgreSQL password comes from the environment, a Colab secret, or
a random per-session value, and is only printed as `***`.

Run parameters:

| Parameter | Value |
|---|---|
| Aircraft | 15 |
| Producer duration | 240 s |
| `ALLOWED_LATENESS_S` | 120 |
| Trigger interval | 5 s |
| Starting offsets | earliest |

### 4.2 Kafka download fix

Preparing the run exposed a weakness in how Kafka was installed. The archive was downloaded under a global time
limit and accepted on a size check alone, so a truncated `.tgz` could pass that check and only fail at
extraction. The run needed a manual extraction cell as a workaround. The download cell now:

1. tries `archive.apache.org` first, which keeps every Kafka release, and falls back to `dlcdn.apache.org`, which
   serves only recent ones;
2. drops the global `--max-time` and aborts only on a stalled transfer (`--speed-limit 10000 --speed-time 60`);
3. checks the archive with **`gzip -t` before extraction**;
4. deletes any partial archive or install directory on error, including `KeyboardInterrupt`, and writes an
   `.install_ok` marker only after a complete extraction;
5. can optionally read and fill a Google Drive cache (`KAFKA_TGZ_CACHE`) so later sessions skip the download.

The manual workaround cell was removed. The executed notebook is archived unchanged under
`docs/runs/run1-bad5a0/`.

### 4.3 Validation harness

`scripts/validate_pipeline.py` compares the database to the injection manifest. It runs eight blocking checks and
one informational check, then exports `metrics.json` and CSV files. Cell 14 then runs the idempotence experiment
of Section 6.

Unit tests cover the producer and the Spark transformations (as batch DataFrames). The streaming plan used by
Query B (watermark, update mode, `foreachBatch`) is exercised on a `rate` source. In this run, cell 9 reported
**18 passed** (none skipped), so the streaming test ran too.

## 5. Evaluation and Results (`run1-bad5a0`)

All figures below come from `docs/runs/run1-bad5a0/` (`metrics.json`, `idempotence.json`, CSV files,
`injections.jsonl`). All nine validation checks passed.

### 5.1 Correctness

| Metric | Result |
|---|---|
| Raw messages in `atc.telemetry.raw` | 3,696 = 3,601 unique positions + 79 duplicates + 16 invalid |
| Stored positions | **3,601**, with **3,601** distinct `event_id` values, **15** aircraft |
| Injected duplicates | **79**, each stored exactly once |
| Late event (+10 min) | **1** injected, **1** flagged `is_late` (measured lag 600,148 ms), **0** contaminated windows |
| `rows_dropped_by_watermark` | **0** |
| Windows | **75**, of which **30** final |
| `metrics_checksum` (Σ `n_msgs`) | **3,599** |
| DLQ | **16/16** invalid messages, **7** distinct reasons |

Each invalid variant maps to exactly one DLQ reason:

| Injected variant | DLQ reason | Count |
|---|---|---|
| altitude as text | `MISSING_OR_INVALID_TYPE:altitude_ft` | 3 |
| invalid `icao24` | `INVALID_ICAO24` | 3 |
| non-octal squawk | `INVALID_SQUAWK` | 2 |
| truncated JSON | `MALFORMED_JSON` | 2 |
| unknown schema version | `UNSUPPORTED_SCHEMA_VERSION` | 2 |
| `lat` out of range | `OUT_OF_RANGE:lat` | 2 |
| missing `lat` | `MISSING_OR_INVALID_TYPE:lat` | 2 |

### 5.2 Alerts and consolidation

There are **8 consolidated alerts**:

| Alert | Count | Detail |
|---|---|---|
| `SQUAWK_7700` | 4 | aircraft SIM100 (scheduled) and SIM111 (random anomaly at t+183 s), two windows each |
| `SQUAWK_7600` | 2 | SIM102, two windows |
| `SQUAWK_7500` | 1 | SIM103, one window |
| `ALTITUDE_EXCURSION` | 1 | SIM101 |

Every alert expected from the manifest is present.

The single altitude alert was triggered by the vertical-rate rule (8,000 ft/min), not by the altitude-delta rule:
its window shows a delta of only 1,800 ft. The aircraft started at 3,800 ft and the simulator floors descents at
2,000 ft.

`batch_audit.csv` records **35 cumulative alert emissions** across the 26 micro-batches of Query B. In update mode,
every batch that updates a window re-emits that window's alerts. The upsert on the deterministic `alert_id` collapses
them into 8 rows. The `atc.alerts` topic held exactly 35 messages before the replay, which matches.

### 5.3 Audit and latency

| Query | Micro-batches | Median `duration_ms` | Median `trigger_ms` |
|---|---|---|---|
| `positions_dlq` | 32 | 7,647.5 | 8,321 |
| `metrics_alerts` | 26 | 7,851.5 | 9,045.5 |
| **Total** | **58** | | |

`duration_ms` comes from `batch_audit.csv` and `trigger_ms` from `query_progress.csv`. Query B held at most
60 state rows.

| Ingest → database latency (on-time positions) | Value |
|---|---|
| p50 | **10,559.3 ms** |
| p95 | **16,752.8 ms** |
| p99 | **21,130.7 ms** |

Median batch times exceed the 5 s trigger interval, so micro-batches ran back to back and the trigger interval
did not bound latency. Given the very small volume (3,696 records in total), the most likely cause is fixed
per-batch overhead rather than data volume: two independent Kafka reads, several Spark actions per batch, one
PostgreSQL connection per partition. This run did not profile it. The p95 exceeds the 15 s objective set in the design document for this environment.

`batch_audit.csv` also shows Σ `n_written` = 3,620 over the `positions_dlq` batches, for 3,601 stored rows. Nineteen duplicates arrived in a
different micro-batch than their original, so per-batch deduplication could not see them. The primary key
absorbed them: **sink idempotency was exercised, not just assumed.**

## 6. Idempotence and Consistency Analysis

### 6.1 Experiment

After run 1, Query A and Query B were restarted with a **new checkpoint** and `TRIGGER_MODE = available_now`.
They re-read `atc.telemetry.raw` from offset 0. This is the worst case, equivalent to losing all checkpoints
or deliberately reprocessing everything. Result (`idempotence.json`): **`idempotent: true`**.

| Key | Before | After | Δ |
|---|---|---|---|
| `positions` | 3,601 | 3,601 | 0 |
| `positions_distinct_event_id` | 3,601 | 3,601 | 0 |
| `positions_late` | 1 | 1 | 0 |
| `metric_windows` | 75 | 75 | 0 |
| `metrics_checksum` | 3,599 | 3,599 | 0 |
| `alerts` | 8 | 8 | 0 |
| `dlq` | 16 | 16 | 0 |
| `batches` (audit only) | 58 | 61 | +3 |

| Kafka topic | Before | After |
|---|---|---|
| `atc.telemetry.raw` (input) | 3,696 | 3,696 |
| `atc.telemetry.dlq` (egress) | 16 | 32 |
| `atc.alerts` (egress) | 35 | 43 |

### 6.2 Analysis

The experiment separates two consistency guarantees.

- **PostgreSQL sinks: effectively exactly-once.** `foreachBatch` gives at-least-once execution, but every write
  is idempotent. Positions and the DLQ table use `DO NOTHING` on natural keys; windows and alerts use upserts with
  deterministic keys. The windows also have deterministic values, because of the replay-stable lateness filter and
  the duplicate-insensitive aggregates. All seven stable keys have Δ = 0, `metrics_checksum` included.
- **Kafka egress: at-least-once.** Spark's Kafka sink is not transactional, so a replay re-publishes:
  - the 16 DLQ records (16 → 32);
  - one message per consolidated alert (35 → 43, i.e. +8), consistent with a single aggregation pass over the
    whole history.

  This is a deliberate trade-off. Consumers deduplicate by original `(partition, offset)` for the DLQ and by
  `alert_id` for alerts.
- **Audit rows grow by design** (58 → 61). Each execution is recorded under its own `run_id`. This is what makes
  replays observable.

The input topic is unchanged (3,696 → 3,696). The replay read the topic again without writing to it.

## 7. Limitations, Threats to Validity and Oral Defense Q&A

### 7.1 Limitations

- **Approximate count.** `metrics_checksum = 3,599` for 3,600 on-time positions (3,601 minus 1 late). Each
  position belongs to exactly one window, so an exact count would give 3,600. The gap of 1 (0.03 %) is consistent
  with the approximation of `approx_count_distinct` (HyperLogLog++), and not with data loss: no rows were dropped
  by the watermark and no window was contaminated. `n_msgs` is therefore an estimate. A stable checksum shows that
  reprocessing gives the same result; it does not prove the count is exact.
- **Finality stalls when input stops.** Only 30 of 75 windows were final. The last recorded watermark was
  17:10:32.065 UTC, so only the windows ending at 17:09 and 17:10 were final (2 × 15 aircraft). After the producer
  stopped, no new event time arrived and the watermark could not advance. Spark has no idle-source timeout for this
  case. The remaining 45 windows are correct but provisional.
- **`rows_dropped_by_watermark = 0` does not demonstrate watermark dropping.** Late records are removed by the
  `is_late` filter before the watermark, so the counter only shows that no *on-time* record was lost. A dedicated
  test with records between the watermark and the lateness bound would be needed to exercise dropping itself.
- **Latency.** The p95 of 16.8 s on a shared Colab VM exceeds the 15 s objective. Batch cost, not data volume,
  dominates.
- **Environment differences.** Colab ran PostgreSQL without TimescaleDB and a lateness bound of 120 s
  (the Docker default is 300 s). The Docker Compose stack was not part of this run.

### 7.2 Threats to validity

- **Single run, small scale.** One execution, 15 aircraft, 240 s of production, 3,696 records. The latency
  percentiles depend on the environment and are not a benchmark.
- **Synthetic data.** The simulator's physics, anomaly mix and fault rates are design choices; real ADS-B noise
  could produce false altitude alerts.
- **Self-built oracle.** The validation script and the injector come from the same authors. The 1:1 mapping
  between injected variants and DLQ reasons, and the agreement between the 35 alert emissions in `batch_audit.csv`
  and the 35 messages in `atc.alerts`, give independent cross-checks.

### 7.3 Oral defense Q&A

**Q1. Why only 30 of 75 windows final, and is that a bug?**
No. A window is final once the watermark passes its end. The watermark is the maximum event time seen minus
120 s. When the producer stopped, it stayed at 17:10:32.065, so only the 30 windows ending at 17:09 and 17:10 were
sealed. With continuous input, every window becomes final about 3 minutes after it starts (1-minute window plus
120 s lateness).

**Q2. `rows_dropped_by_watermark = 0`: so how was the late event handled?**
Before the watermark. Lateness is defined as broker `LogAppendTime` minus event time, and records over the bound
are filtered out of the aggregation path but stored with `is_late = true`. The 10-minute event was flagged
(lag 600,148 ms) and contaminated no window. Relying on the watermark alone would make replays
order-dependent: in a fresh replay the first batch has no watermark and would include it.

**Q3. 35 alerts or 8 alerts, which is it?**
Both, at different levels. Thirty-five is the number of alert emissions: update mode re-emits an alert each time
its window is updated, which is what `batch_audit.csv` counts and what `atc.alerts` received. Eight is the number
of distinct alerts after the upsert on `alert_id = hash(icao24 | type | window_start)`. The 8 split into
`SQUAWK_7700` ×4, `SQUAWK_7600` ×2, `SQUAWK_7500` ×1 and `ALTITUDE_EXCURSION` ×1.

**Q4. What if it runs twice?**
The database does not change. We tested the worst case, a new checkpoint re-reading from offset 0: all seven stable
counts had Δ = 0. The Kafka output topics do receive copies (DLQ 16 → 32, alerts 35 → 43). Spark's Kafka sink is
at-least-once, so consumers must deduplicate by key.

**Q5. Why is `metrics_checksum` 3,599 and not 3,601?**
Two separate effects. First, one of the 3,601 positions is the late event, which is excluded from windows by design,
leaving 3,600. Second, `n_msgs` uses `approx_count_distinct`, chosen because duplicates cannot inflate it. The
remaining gap of 1 is consistent with that approximation, and the checksum is identical after replay.

**Q6. Why not Flink, or exactly-once Kafka transactions?**
Flink would cut latency but adds operational weight beyond a zero-cost student setup, and its Python API is less
mature. Spark's Kafka sink has no transactional mode. Idempotent keyed upserts give exactly-once *effects* where it
matters, in the system of record, and we make the at-least-once boundary explicit.

**Q7. Is the data personal?**
Not with the default simulator, whose identifiers and callsigns are fictitious. With real OpenSky data, `icao24`
together with a position can identify an aircraft's owner, which is indirectly personal data under GDPR.
Mitigations:

- data minimisation;
- an optional keyed-HMAC pseudonymisation of `icao24`, with the callsign dropped;
- limited retention: 7 days for positions, 30 days for aggregates;
- no secrets in code.

## Reproducibility

```bash
docker compose up -d --build            # local stack (Kafka, TimescaleDB, Spark, Streamlit)
python scripts/validate_pipeline.py     # checks + metrics export
pytest -q                               # unit and Spark transformation tests
```

In Colab, run `notebooks/atc_pipeline_colab.ipynb` from top to bottom. The artifacts of the run reported here are
in `docs/runs/run1-bad5a0/`.
