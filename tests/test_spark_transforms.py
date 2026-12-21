"""Tests des transformations Spark en mode batch (nécessite Java + pyspark ; ignorés sinon)."""
import base64
import json
import os
import shutil

import pytest

pyspark = pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java absent : tests Spark ignorés", allow_module_level=True)

from pyspark.sql import SparkSession  # noqa: E402

from atc_producer.injector import INVALID_VARIANTS, make_invalid  # noqa: E402
from atc_producer.simulator import FleetSimulator  # noqa: E402
from atc_stream.transforms import (derive_alerts, invalid_rows, parse_kafka, valid_rows,  # noqa: E402
                                   validate, window_metrics)

T0 = 1_800_000_000_000


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.json.enablePartialResults", "true")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def kafka_df(spark, records):
    """Simule les colonnes de la source Kafka. Construit en SQL (VALUES) : aucun worker Python
    n'est lancé, ce qui rend les tests portables (Windows, versions récentes de Python)."""
    def b64(x):
        return "NULL" if x is None else f"'{base64.b64encode(x).decode()}'"
    rows = ", ".join(f"({b64(k.encode() if k else None)}, {b64(v)}, {i}, {ts})"
                     for i, (k, v, ts) in enumerate(records))
    return spark.sql(f"""
        SELECT unbase64(k) AS key, unbase64(v) AS value, 'atc.telemetry.raw' AS topic, 0 AS partition,
               CAST(o AS BIGINT) AS offset, timestamp_millis(CAST(ts AS BIGINT)) AS timestamp
        FROM VALUES {rows} AS t(k, v, o, ts)""")


def test_validation_routes_and_flags(spark):
    sim = FleetSimulator(n_aircraft=3, seed=1, random_anomaly_rate=0.0)
    msgs = sim.step(T0)
    recs = [(m["icao24"], json.dumps(m).encode(), T0 + 200) for m in msgs]
    for v in sorted(INVALID_VARIANTS):
        k, raw = make_invalid(msgs[0], v)
        recs.append((k, raw, T0 + 200))
    late = dict(msgs[1], event_time_ms=T0 - 600_000)
    recs.append((late["icao24"], json.dumps(late).encode(), T0 + 200))

    v = validate(parse_kafka(kafka_df(spark, recs)), allowed_lateness_s=300, max_future_skew_s=300)
    good = valid_rows(v).collect()
    bad = invalid_rows(v).collect()
    assert len(good) == 4 and len(bad) == len(INVALID_VARIANTS)
    assert sum(r.is_late for r in good) == 1
    # Les invalides sont dans l'ordre alphabétique des variantes, après les 3 messages valides.
    got = {r.kafka_offset: r.error_reason for r in bad}
    expected = {3 + i: INVALID_VARIANTS[v] for i, v in enumerate(sorted(INVALID_VARIANTS))}
    assert got == expected


def test_windows_and_alerts(spark):
    sim = FleetSimulator(n_aircraft=4, seed=1, random_anomaly_rate=0.0)
    msgs = [m for t in range(130) for m in sim.step(T0 + t * 1000)]
    recs = [(m["icao24"], json.dumps(m).encode(), m["event_time_ms"] + 100) for m in msgs]
    def metrics(records):
        v = valid_rows(validate(parse_kafka(kafka_df(spark, records)), 300, 300))
        return window_metrics(v, "1 minute")

    m = metrics(recs + recs[:50])  # 50 doublons
    alerts = {r.alert_type for r in derive_alerts(m, 3000, 6000).collect()}
    assert {"SQUAWK_7700", "SQUAWK_7600", "ALTITUDE_EXCURSION"} <= alerts
    # Les doublons ne changent aucun agrégat (fonctions insensibles aux doublons).
    key = lambda r: (r.icao24, r.window_start)  # noqa: E731
    assert sorted(m.collect(), key=key) == sorted(metrics(recs).collect(), key=key)


@pytest.mark.skipif(os.name == "nt" and not os.environ.get("HADOOP_HOME"),
                    reason="streaming Spark sous Windows : winutils.exe (HADOOP_HOME) requis pour le checkpoint")
def test_streaming_query_update_mode_with_foreach_batch(spark, tmp_path):
    """Même plan que la requête metrics_alerts (watermark + fenêtres + update + foreachBatch),
    alimenté par la source `rate` à la place de Kafka."""
    from pyspark.sql import functions as F
    from atc_stream.transforms import metrics_stream

    rate = spark.readStream.format("rate").option("rowsPerSecond", 20).load()
    payload = F.to_json(F.struct(
        F.lit(1).alias("schema_version"), F.expr("uuid()").alias("event_id"), F.lit("a1b2c3").alias("icao24"),
        F.lit("SIM001").alias("callsign"), F.expr("unix_millis(timestamp)").alias("event_time_ms"),
        F.lit(48.8).alias("lat"), F.lit(2.3).alias("lon"), (F.lit(30000.0) - F.col("value") * 50).alias("altitude_ft"),
        F.lit(250.0).alias("ground_speed_kt"), F.lit(90.0).alias("heading_deg"),
        F.lit(-7000.0).alias("vertical_rate_fpm"), F.lit("7700").alias("squawk")))
    src = rate.select(F.lit("a1b2c3").cast("binary").alias("key"), payload.cast("binary").alias("value"),
                      F.lit("t").alias("topic"), F.lit(0).alias("partition"), F.col("value").alias("offset"),
                      "timestamp")
    seen = []

    def handle(df, batch_id):
        seen.extend(r.alert_type for r in derive_alerts(df, 3000, 6000).collect())

    q = (metrics_stream(parse_kafka(src), 300, 300, "1 minute").writeStream.outputMode("update")
         .foreachBatch(handle).option("checkpointLocation", str(tmp_path / "ckpt"))
         .trigger(processingTime="1 second").start())
    try:
        q.awaitTermination(8)
        q.processAllAvailable()
    finally:
        q.stop()
    assert q.exception() is None
    assert {"SQUAWK_7700", "ALTITUDE_EXCURSION"} <= set(seen)
