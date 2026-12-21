"""Job Spark Structured Streaming : Kafka -> validation/DLQ -> PostgreSQL + alertes.

Deux requêtes indépendantes, chacune avec son checkpoint :

  positions_dlq   (sans état)  : parse + valide chaque message ; valides -> aircraft_positions
                                 (ON CONFLICT DO NOTHING), invalides -> topic DLQ + dlq_messages.
  metrics_alerts  (avec état)  : valides non tardifs -> watermark -> fenêtres tumbling 1 min par avion
                                 -> flight_metrics_1m (upsert) -> alertes (upsert) + topic atc.alerts.

Lancement :
  docker compose up spark                      (spark-submit, voir docker-compose.yml)
  python spark/stream_job.py                   (pyspark installé par pip, ex. Colab)
Toute la configuration passe par des variables d'environnement (cf. atc_stream/config.py).
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
# Les workers Python de Spark doivent aussi pouvoir importer atc_stream.
os.environ["PYTHONPATH"] = HERE + os.pathsep + os.environ.get("PYTHONPATH", "")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from atc_stream import sinks  # noqa: E402
from atc_stream.config import Config  # noqa: E402
from atc_stream.listener import ProgressListener  # noqa: E402
from atc_stream.transforms import (derive_alerts, invalid_rows, metrics_stream, parse_kafka,  # noqa: E402
                                   valid_rows, validate)

log = logging.getLogger("atc_stream")
DEFAULT_PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
AUDIT_SQL = """
INSERT INTO batch_audit (run_id, query_name, batch_id, n_input, n_valid, n_invalid, n_late, n_written, n_alerts, duration_ms)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id, query_name, batch_id) DO UPDATE SET
  n_input = EXCLUDED.n_input, n_valid = EXCLUDED.n_valid, n_invalid = EXCLUDED.n_invalid,
  n_late = EXCLUDED.n_late, n_written = EXCLUDED.n_written, n_alerts = EXCLUDED.n_alerts,
  duration_ms = EXCLUDED.duration_ms, processed_at = now()"""


def build_spark() -> SparkSession:
    b = (SparkSession.builder.appName("atc-telemetry-stream")
         .config("spark.jars.packages", os.environ.get("SPARK_PACKAGES", DEFAULT_PACKAGES))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "6"))
         # Un champ au mauvais type n'invalide que ce champ (raison DLQ plus précise).
         .config("spark.sql.json.enablePartialResults", "true")
         .config("spark.sql.streaming.stopGracefullyOnShutdown", "true"))
    if os.environ.get("SPARK_MASTER"):
        b = b.master(os.environ["SPARK_MASTER"])
    if os.environ.get("IVY_DIR"):
        b = b.config("spark.jars.ivy", os.environ["IVY_DIR"])
    return b.getOrCreate()


def wait_for_postgres(cfg: Config, timeout_s: int = 120) -> None:
    import psycopg2
    deadline = time.time() + timeout_s
    while True:
        try:
            psycopg2.connect(**cfg.pg_params).close()
            return
        except psycopg2.OperationalError as exc:
            if time.time() > deadline:
                raise
            log.info("PostgreSQL pas encore prêt (%s), nouvel essai...", str(exc).strip()[:80])
            time.sleep(3)


def ensure_schema(cfg: Config) -> None:
    path = os.environ.get("SCHEMA_SQL", os.path.join(HERE, "..", "sql", "init", "01_schema.sql"))
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            sinks.execute(cfg.pg_params, f.read())
        log.info("schéma appliqué (idempotent) : %s", path)


# --------------------------------------------------------------------------- foreachBatch
def make_positions_handler(cfg: Config):
    def handle(batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        v = validate(batch_df, cfg.allowed_lateness_s, cfg.max_future_skew_s).persist()
        try:
            s = v.agg(F.count(F.lit(1)).alias("n"),
                      F.sum(F.when(F.col("error_reason").isNull(), 1).otherwise(0)).alias("valid"),
                      F.sum(F.when(F.col("error_reason").isNull() & F.col("is_late"), 1).otherwise(0)).alias("late"),
                      ).first()
            n, n_valid, n_late = s["n"], s["valid"] or 0, s["late"] or 0
            n_invalid = n - n_valid
            good = sinks.to_ms(valid_rows(v), "kafka_ts").dropDuplicates(["event_id"])
            n_written = 0
            if n_valid:
                n_written = good.count()
                sinks.write_pg(good, cfg.pg_params, sinks.POSITIONS_SQL, sinks.POSITIONS_TPL, sinks.POSITIONS_COLS)
            if n_invalid:
                bad = sinks.to_ms(invalid_rows(v), "kafka_ts")
                sinks.write_pg(bad, cfg.pg_params, sinks.DLQ_SQL, sinks.DLQ_TPL, sinks.DLQ_COLS)
                envelope = F.to_json(F.struct("error_reason", "source_topic", F.col("kafka_partition").alias("partition"),
                                              F.col("kafka_offset").alias("offset"), "kafka_ts", "raw_value",
                                              F.lit(batch_id).alias("batch_id")))
                sinks.write_kafka(bad.select(F.col("kafka_key").alias("key"), envelope.alias("value")),
                                  cfg.kafka_bootstrap, cfg.topic_dlq)
            sinks.execute(cfg.pg_params, AUDIT_SQL, (cfg.run_id, "positions_dlq", batch_id, n, n_valid, n_invalid,
                                                     n_late, n_written, 0, int((time.time() - t0) * 1000)))
            log.info("positions_dlq batch=%s entrée=%s valides=%s invalides=%s tardifs=%s",
                     batch_id, n, n_valid, n_invalid, n_late)
        finally:
            v.unpersist()
    return handle


def make_metrics_handler(cfg: Config):
    def handle(batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        m = batch_df.persist()
        try:
            n = m.count()
            n_alerts = 0
            if n:
                mm = sinks.to_ms(m, "window_start", "window_end", "first_event_time", "last_event_time")
                sinks.write_pg(mm, cfg.pg_params, sinks.METRICS_SQL, sinks.METRICS_TPL, sinks.METRICS_COLS)
                alerts = sinks.to_ms(derive_alerts(m, cfg.alt_delta_threshold_ft, cfg.vrate_threshold_fpm),
                                     "window_start", "window_end").persist()
                n_alerts = alerts.count()
                if n_alerts:
                    sinks.write_pg(alerts, cfg.pg_params, sinks.ALERTS_SQL, sinks.ALERTS_TPL, sinks.ALERTS_COLS)
                    payload = F.to_json(F.struct("alert_id", "icao24", "callsign", "alert_type", "severity",
                                                 "window_start", "window_end", "details"))
                    sinks.write_kafka(alerts.select(F.col("icao24").alias("key"), payload.alias("value")),
                                      cfg.kafka_bootstrap, cfg.topic_alerts)
                alerts.unpersist()
            sinks.execute(cfg.pg_params, AUDIT_SQL, (cfg.run_id, "metrics_alerts", batch_id, n, n, 0, 0, n,
                                                     n_alerts, int((time.time() - t0) * 1000)))
            if n:
                log.info("metrics_alerts batch=%s fenêtres=%s alertes=%s", batch_id, n, n_alerts)
        finally:
            m.unpersist()
    return handle


# --------------------------------------------------------------------------- main
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = Config()
    log.info("run_id=%s kafka=%s pg=%s:%s/%s checkpoints=%s retard_autorisé=%ss trigger=%s",
             cfg.run_id, cfg.kafka_bootstrap, cfg.pg_host, cfg.pg_port, cfg.pg_db,
             cfg.checkpoint_dir, cfg.allowed_lateness_s, cfg.trigger_mode)
    wait_for_postgres(cfg)
    ensure_schema(cfg)

    spark = build_spark()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    spark.streams.addListener(ProgressListener(cfg.pg_params, cfg.run_id))

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
           .option("subscribe", cfg.topic_raw)
           .option("startingOffsets", cfg.starting_offsets)
           .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
           .option("failOnDataLoss", "false")   # rétention Kafka dépassée : on continue, et on le signale
           .load())
    parsed = parse_kafka(raw)

    def with_trigger(w):
        return w.trigger(availableNow=True) if cfg.trigger_mode == "available_now" \
            else w.trigger(processingTime=cfg.trigger_interval)

    q_positions = with_trigger(
        parsed.writeStream.queryName("positions_dlq")
        .foreachBatch(make_positions_handler(cfg))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_dir, "positions_dlq"))).start()

    metrics = metrics_stream(parsed, cfg.allowed_lateness_s, cfg.max_future_skew_s, cfg.window_duration)
    q_metrics = with_trigger(
        metrics.writeStream.queryName("metrics_alerts")
        .outputMode("update")
        .foreachBatch(make_metrics_handler(cfg))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_dir, "metrics_alerts"))).start()

    queries = [q_positions, q_metrics]
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    deadline = time.time() + cfg.run_seconds if cfg.run_seconds > 0 else None

    failed = None
    while any(q.isActive for q in queries) and not stop["flag"]:
        failed = next((q for q in queries if q.exception() is not None), None)
        if failed or (deadline and time.time() >= deadline):
            break
        time.sleep(2)
    for q in queries:
        if q.isActive:
            q.stop()
    failed = failed or next((q for q in queries if q.exception() is not None), None)
    spark.stop()
    if failed:
        log.error("requête %s en échec : %s", failed.name, failed.exception())
        return 1
    log.info("arrêt propre")
    return 0


if __name__ == "__main__":
    sys.exit(main())
