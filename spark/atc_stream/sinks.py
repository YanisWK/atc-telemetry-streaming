"""Écritures idempotentes vers PostgreSQL (INSERT ... ON CONFLICT) depuis foreachBatch.

Les fonctions `_write_partition` s'exécutent côté exécuteurs : elles ne reçoivent que des
objets sérialisables (dict de connexion, SQL, liste de colonnes).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

POSITIONS_COLS = ["event_id", "event_time_ms", "icao24", "callsign", "lat", "lon", "altitude_ft",
                  "ground_speed_kt", "heading_deg", "vertical_rate_fpm", "squawk", "on_ground",
                  "is_emergency", "is_late", "ingest_lag_ms", "source", "seq",
                  "kafka_partition", "kafka_offset", "kafka_ts_ms"]
POSITIONS_SQL = """
INSERT INTO aircraft_positions (event_id, event_time, icao24, callsign, lat, lon, altitude_ft,
  ground_speed_kt, heading_deg, vertical_rate_fpm, squawk, on_ground, is_emergency, is_late,
  ingest_lag_ms, source, seq, kafka_partition, kafka_offset, kafka_ts)
VALUES %s
ON CONFLICT (event_id, event_time) DO NOTHING"""
POSITIONS_TPL = ("(%s::uuid, to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                 " %s, %s, %s, %s, %s, to_timestamp(%s / 1000.0))")

DLQ_COLS = ["source_topic", "kafka_partition", "kafka_offset", "kafka_key", "kafka_ts_ms", "error_reason", "raw_value"]
DLQ_SQL = """
INSERT INTO dlq_messages (source_topic, source_partition, source_offset, kafka_key, kafka_ts, error_reason, raw_value)
VALUES %s
ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING"""
DLQ_TPL = "(%s, %s, %s, %s, to_timestamp(%s / 1000.0), %s, %s)"

METRICS_COLS = ["icao24", "window_start_ms", "window_end_ms", "callsign", "n_msgs", "min_alt_ft", "max_alt_ft",
                "alt_delta_ft", "max_abs_vrate_fpm", "max_ground_speed_kt", "emergency_squawks",
                "first_event_time_ms", "last_event_time_ms"]
METRICS_SQL = """
INSERT INTO flight_metrics_1m (icao24, window_start, window_end, callsign, n_msgs, min_alt_ft, max_alt_ft,
  alt_delta_ft, max_abs_vrate_fpm, max_ground_speed_kt, emergency_squawks, first_event_time, last_event_time)
VALUES %s
ON CONFLICT (icao24, window_start) DO UPDATE SET
  window_end = EXCLUDED.window_end, callsign = EXCLUDED.callsign, n_msgs = EXCLUDED.n_msgs,
  min_alt_ft = EXCLUDED.min_alt_ft, max_alt_ft = EXCLUDED.max_alt_ft, alt_delta_ft = EXCLUDED.alt_delta_ft,
  max_abs_vrate_fpm = EXCLUDED.max_abs_vrate_fpm, max_ground_speed_kt = EXCLUDED.max_ground_speed_kt,
  emergency_squawks = EXCLUDED.emergency_squawks, first_event_time = EXCLUDED.first_event_time,
  last_event_time = EXCLUDED.last_event_time, updated_at = now()"""
METRICS_TPL = ("(%s, to_timestamp(%s / 1000.0), to_timestamp(%s / 1000.0), %s, %s, %s, %s, %s, %s, %s,"
               " %s::text[], to_timestamp(%s / 1000.0), to_timestamp(%s / 1000.0))")

ALERTS_COLS = ["alert_id", "icao24", "callsign", "alert_type", "severity", "window_start_ms", "window_end_ms", "details"]
# first_detected_at et acknowledged ne sont pas écrasés : un rejeu ne ré-ouvre pas une alerte acquittée.
ALERTS_SQL = """
INSERT INTO alerts (alert_id, icao24, callsign, alert_type, severity, window_start, window_end, details)
VALUES %s
ON CONFLICT (alert_id) DO UPDATE SET
  details = EXCLUDED.details, callsign = EXCLUDED.callsign, last_updated_at = now()"""
ALERTS_TPL = "(%s, %s, %s, %s, %s, to_timestamp(%s / 1000.0), to_timestamp(%s / 1000.0), %s::jsonb)"


def to_ms(df: DataFrame, *cols: str) -> DataFrame:
    """Timestamps Spark -> epoch ms : évite toute conversion de fuseau côté Python."""
    for c in cols:
        df = df.withColumn(f"{c}_ms", F.expr(f"unix_millis({c})"))
    return df


def _write_partition(rows, pg_params: dict, sql: str, template: str, cols: list[str], page_size: int = 1000):
    import psycopg2
    from psycopg2.extras import execute_values

    batch = [tuple(r[c] for c in cols) for r in rows]
    if not batch:
        return
    conn = psycopg2.connect(**pg_params)
    try:
        with conn, conn.cursor() as cur:  # une transaction par partition
            execute_values(cur, sql, batch, template=template, page_size=page_size)
    finally:
        conn.close()


def write_pg(df: DataFrame, pg_params: dict, sql: str, template: str, cols: list[str]) -> None:
    df.select(*cols).foreachPartition(lambda rows: _write_partition(rows, pg_params, sql, template, cols))


def execute(pg_params: dict, sql: str, args: tuple | None = None) -> None:
    import psycopg2
    conn = psycopg2.connect(**pg_params)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql, args)
    finally:
        conn.close()


def write_kafka(df: DataFrame, bootstrap: str, topic: str) -> None:
    """df doit contenir les colonnes `key` et `value` (string). Livraison au-moins-une-fois."""
    (df.selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
       .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save())
