"""Transformations pures (testables en batch) : parsing, validation, agrégats, alertes."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

EMERGENCY_SQUAWKS = ["7500", "7600", "7700"]
SEVERITY = {"SQUAWK_7500": "CRITICAL", "SQUAWK_7700": "CRITICAL", "SQUAWK_7600": "HIGH",
            "ALTITUDE_EXCURSION": "HIGH"}

TELEMETRY_SCHEMA = T.StructType([
    T.StructField("schema_version", T.IntegerType()),
    T.StructField("event_id", T.StringType()),
    T.StructField("icao24", T.StringType()),
    T.StructField("callsign", T.StringType()),
    T.StructField("event_time_ms", T.LongType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("altitude_ft", T.DoubleType()),
    T.StructField("ground_speed_kt", T.DoubleType()),
    T.StructField("heading_deg", T.DoubleType()),
    T.StructField("vertical_rate_fpm", T.DoubleType()),
    T.StructField("squawk", T.StringType()),
    T.StructField("on_ground", T.BooleanType()),
    T.StructField("source", T.StringType()),
    T.StructField("seq", T.LongType()),
])
REQUIRED = ["event_id", "icao24", "event_time_ms", "lat", "lon", "altitude_ft",
            "ground_speed_kt", "heading_deg", "vertical_rate_fpm", "squawk"]
RANGES = {"lat": (-90, 90), "lon": (-180, 180), "altitude_ft": (-2000, 60000),
          "ground_speed_kt": (0, 1000), "heading_deg": (0, 360), "vertical_rate_fpm": (-20000, 20000)}
UUID_RE = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"


def parse_kafka(raw: DataFrame) -> DataFrame:
    """Colonnes Kafka -> colonnes brutes + struct `j` issue du JSON (mode PERMISSIVE)."""
    return (raw.select(
                F.col("key").cast("string").alias("kafka_key"),
                F.col("value").cast("string").alias("raw_value"),
                F.col("topic").alias("source_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_ts"))
            .withColumn("j", F.from_json("raw_value", TELEMETRY_SCHEMA)))


def _first_error(rules: list[tuple[Column, str]]) -> Column:
    # La première règle vraie donne la raison ; une condition NULL (champ absent) est ignorée.
    return F.coalesce(*[F.when(cond, F.lit(reason)) for cond, reason in rules])


def validate(parsed: DataFrame, allowed_lateness_s: int, max_future_skew_s: int) -> DataFrame:
    """Ajoute `error_reason` (NULL si valide) et les colonnes dérivées (event_time, is_late...)."""
    j = F.col("j")
    all_null = F.coalesce(*[j[f.name].cast("string") for f in TELEMETRY_SCHEMA.fields]).isNull()
    kafka_ms = F.expr("unix_millis(kafka_ts)")
    rules: list[tuple[Column, str]] = [
        (F.col("raw_value").isNull() | (F.trim("raw_value") == ""), "EMPTY_PAYLOAD"),
        (j.isNull() | all_null, "MALFORMED_JSON"),
        (j["schema_version"].isNull() | (j["schema_version"] != 1), "UNSUPPORTED_SCHEMA_VERSION"),
        *[(j[f].isNull(), f"MISSING_OR_INVALID_TYPE:{f}") for f in REQUIRED],
        (~j["event_id"].rlike(UUID_RE), "INVALID_EVENT_ID"),
        (~j["icao24"].rlike("^[0-9a-f]{6}$"), "INVALID_ICAO24"),
        (~j["squawk"].rlike("^[0-7]{4}$"), "INVALID_SQUAWK"),
        *[((j[f] < lo) | (j[f] > hi), f"OUT_OF_RANGE:{f}") for f, (lo, hi) in RANGES.items()],
        (F.col("kafka_key").isNotNull() & (F.col("kafka_key") != j["icao24"]), "KEY_MISMATCH"),
        (j["event_time_ms"] > kafka_ms + F.lit(max_future_skew_s * 1000), "EVENT_TIME_IN_FUTURE"),
    ]
    lag_ms = kafka_ms - j["event_time_ms"]
    return (parsed
            .withColumn("error_reason", _first_error(rules))
            .withColumn("event_time", F.expr("timestamp_millis(j.event_time_ms)"))
            .withColumn("ingest_lag_ms", lag_ms)
            # Retard défini sur des attributs du message (horodatage Kafka CreateTime - event_time) :
            # même verdict à chaque rejeu, contrairement à un test sur l'heure de traitement.
            .withColumn("is_late", F.coalesce(lag_ms > F.lit(allowed_lateness_s * 1000), F.lit(False))))


def valid_rows(validated: DataFrame) -> DataFrame:
    j = F.col("j")
    return (validated.filter(F.col("error_reason").isNull())
            .select(
                j["event_id"].alias("event_id"), "event_time", j["event_time_ms"].alias("event_time_ms"),
                j["icao24"].alias("icao24"), F.upper(F.trim(j["callsign"])).alias("callsign"),
                j["lat"].alias("lat"), j["lon"].alias("lon"), j["altitude_ft"].alias("altitude_ft"),
                j["ground_speed_kt"].alias("ground_speed_kt"), j["heading_deg"].alias("heading_deg"),
                j["vertical_rate_fpm"].alias("vertical_rate_fpm"), j["squawk"].alias("squawk"),
                F.coalesce(j["on_ground"], F.lit(False)).alias("on_ground"),
                j["squawk"].isin(EMERGENCY_SQUAWKS).alias("is_emergency"),
                "is_late", "ingest_lag_ms",
                j["source"].alias("source"), j["seq"].alias("seq"),
                "kafka_partition", "kafka_offset", "kafka_ts"))


def invalid_rows(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("error_reason").isNotNull()).select(
        "source_topic", "kafka_partition", "kafka_offset", "kafka_key", "kafka_ts", "error_reason", "raw_value")


def window_metrics(valid: DataFrame, window_duration: str) -> DataFrame:
    """Agrégats par avion et fenêtre tumbling. Toutes les fonctions sont insensibles aux doublons
    (min/max/collect_set/approx_count_distinct sur event_id) : un doublon qui passerait ne fausse rien."""
    emergency = F.when(F.col("squawk").isin(EMERGENCY_SQUAWKS), F.col("squawk"))
    return (valid.groupBy(F.window("event_time", window_duration).alias("w"), "icao24")
            .agg(F.max("callsign").alias("callsign"),
                 F.approx_count_distinct("event_id").alias("n_msgs"),
                 F.min("altitude_ft").alias("min_alt_ft"),
                 F.max("altitude_ft").alias("max_alt_ft"),
                 F.max(F.abs("vertical_rate_fpm")).alias("max_abs_vrate_fpm"),
                 F.max("ground_speed_kt").alias("max_ground_speed_kt"),
                 F.collect_set(emergency).alias("emergency_squawks"),
                 F.min("event_time").alias("first_event_time"),
                 F.max("event_time").alias("last_event_time"))
            .select("icao24", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "callsign", "n_msgs", "min_alt_ft", "max_alt_ft",
                    (F.col("max_alt_ft") - F.col("min_alt_ft")).alias("alt_delta_ft"),
                    "max_abs_vrate_fpm", "max_ground_speed_kt", "emergency_squawks",
                    "first_event_time", "last_event_time"))


def metrics_stream(parsed: DataFrame, allowed_lateness_s: int, max_future_skew_s: int,
                   window_duration: str) -> DataFrame:
    """Flux d'agrégats de la requête metrics_alerts.

    Les événements « en retard » (définis par le message lui-même) sont écartés AVANT l'agrégat :
    le résultat ne dépend pas de l'ordre d'arrivée, donc un rejeu redonne les mêmes fenêtres.
    Le watermark (même valeur) borne la taille de l'état et marque la finalisation des fenêtres.
    """
    valid = (valid_rows(validate(parsed, allowed_lateness_s, max_future_skew_s))
             .filter(~F.col("is_late"))
             .withWatermark("event_time", f"{allowed_lateness_s} seconds"))
    return window_metrics(valid, window_duration)


def derive_alerts(metrics: DataFrame, alt_delta_ft: float, vrate_fpm: float) -> DataFrame:
    """Une alerte par (avion, type, fenêtre) ; alert_id déterministe => upsert idempotent."""
    base = ["icao24", "callsign", "window_start", "window_end"]
    squawk_alerts = (metrics.select(*base, F.explode("emergency_squawks").alias("squawk"), "max_alt_ft", "n_msgs")
                     .withColumn("alert_type", F.concat(F.lit("SQUAWK_"), "squawk"))
                     .withColumn("details", F.to_json(F.struct("squawk", "max_alt_ft", "n_msgs"))))
    alt_alerts = (metrics.filter((F.col("alt_delta_ft") >= alt_delta_ft) | (F.col("max_abs_vrate_fpm") >= vrate_fpm))
                  .select(*base, F.lit("ALTITUDE_EXCURSION").alias("alert_type"),
                          F.to_json(F.struct("min_alt_ft", "max_alt_ft", "alt_delta_ft", "max_abs_vrate_fpm"))
                          .alias("details")))
    sev = F.create_map(*[x for k, v in SEVERITY.items() for x in (F.lit(k), F.lit(v))])
    return (squawk_alerts.select(*base, "alert_type", "details").unionByName(alt_alerts)
            .withColumn("severity", sev[F.col("alert_type")])
            .withColumn("alert_id", F.sha2(F.concat_ws("|", "icao24", "alert_type",
                                                       F.expr("unix_millis(window_start)").cast("string")), 256)
                        .substr(1, 32)))
