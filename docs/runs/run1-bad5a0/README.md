# Run `run1-bad5a0` — Colab, embedded mode

Curated artifacts of one full notebook execution (`notebooks/atc_pipeline_colab.ipynb`, embedded mode:
Kafka 3.8.1 KRaft, PostgreSQL without TimescaleDB, Spark 3.5.3 `local[*]`).
Parameters: 15 aircraft, producer for 240 s, `ALLOWED_LATENESS_S = 120`, trigger 5 s.

| File | Produced by | Content |
|---|---|---|
| `metrics.json` | `scripts/validate_pipeline.py` (cell 12) | counts, 9 checks, `ingest_to_db_ms` p50/p95/p99 |
| `idempotence.json` | cell 14 | table counts and Kafka topic sizes before/after a full replay with a fresh checkpoint |
| `alerts.csv` | `validate_pipeline.py` | consolidated `alerts` table |
| `batch_audit.csv` | `validate_pipeline.py` | one row per micro-batch (run 1 only) |
| `query_progress.csv` | `validate_pipeline.py` | StreamingQueryListener: rows, trigger time, watermark, state |
| `dlq_by_reason.csv` | `validate_pipeline.py` | DLQ counts per `error_reason` |
| `latency.csv` | `validate_pipeline.py` | ingest→DB latency percentiles |
| `injections.jsonl` | producer `--manifest` | ground truth: duplicates, invalid variants, late event, anomalies |
| `atc_pipeline_colab.executed.ipynb` | Colab | notebook as executed (with outputs), before the cell 7 download fix |

Not versioned (see `.gitignore`): raw Kafka/Spark/producer logs, checkpoints, `atc_outputs.zip`.
Secret scan: no password, token or key in these files. The notebook reads the PostgreSQL password from
the environment, a Colab secret or a random per-session value, and only ever prints `PG_PASSWORD=***`.
