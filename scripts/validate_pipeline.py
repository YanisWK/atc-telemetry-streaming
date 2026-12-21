"""Vérifie le pipeline de bout en bout à partir de la base et exporte les métriques.

  python scripts/validate_pipeline.py --manifest outputs/injections.jsonl --export-dir outputs

Variables : PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD (ou fichier .env à la racine).
Code retour 0 si tous les contrôles bloquants passent.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

COUNTS_SQL = {
    "positions": "SELECT count(*) FROM aircraft_positions",
    "positions_distinct_event_id": "SELECT count(DISTINCT event_id) FROM aircraft_positions",
    "positions_late": "SELECT count(*) FROM aircraft_positions WHERE is_late",
    "aircraft": "SELECT count(DISTINCT icao24) FROM aircraft_positions",
    "metric_windows": "SELECT count(*) FROM flight_metrics_1m",
    "metric_windows_final": "SELECT count(*) FROM v_flight_metrics_status WHERE is_final",
    "metrics_checksum": "SELECT coalesce(sum(n_msgs), 0) FROM flight_metrics_1m",
    "alerts": "SELECT count(*) FROM alerts",
    "dlq": "SELECT count(*) FROM dlq_messages",
    "batches": "SELECT count(*) FROM batch_audit",
    "rows_dropped_by_watermark": "SELECT coalesce(sum(rows_dropped_by_watermark), 0) FROM query_progress",
}


def load_dotenv() -> None:
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())
    for src, dst in (("POSTGRES_PASSWORD", "PG_PASSWORD"), ("POSTGRES_USER", "PG_USER"), ("POSTGRES_DB", "PG_DB")):
        if src in os.environ:
            os.environ.setdefault(dst, os.environ[src])


def connect():
    import psycopg2
    return psycopg2.connect(host=os.environ.get("PG_HOST", "localhost"), port=int(os.environ.get("PG_PORT", "5432")),
                            dbname=os.environ.get("PG_DB", "atc"), user=os.environ.get("PG_USER", "atc"),
                            password=os.environ["PG_PASSWORD"], connect_timeout=10)


def scalar(cur, sql: str, args=None):
    cur.execute(sql, args)
    return cur.fetchone()[0]


def snapshot(cur) -> dict:
    return {k: int(scalar(cur, s)) for k, s in COUNTS_SQL.items()}


def read_manifest(path: str | None, settle_s: float = 30.0) -> list[dict]:
    """Injections assez anciennes pour avoir été traitées (le producteur peut tourner en continu)."""
    if not path or not Path(path).exists():
        return []
    cutoff_ms = (datetime.now(timezone.utc).timestamp() - settle_s) * 1000
    entries = [json.loads(l) for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]
    return [e for e in entries if e.get("emitted_at_ms", 0) <= cutoff_ms]


def run_checks(cur, manifest: list[dict]) -> list[dict]:
    s = snapshot(cur)
    checks = []

    def check(name: str, ok: bool, detail: str, blocking: bool = True):
        checks.append({"check": name, "status": "PASS" if ok else ("FAIL" if blocking else "WARN"),
                       "detail": detail, "blocking": blocking})

    check("positions ingérées", s["positions"] > 0, f"{s['positions']} positions, {s['aircraft']} avions")
    check("aucun doublon stocké", s["positions"] == s["positions_distinct_event_id"],
          f"{s['positions']} lignes / {s['positions_distinct_event_id']} event_id distincts")

    dups = {m["event_id"] for m in manifest if m.get("type") == "DUPLICATE"}
    if dups:
        cur.execute("SELECT event_id::text, count(*) FROM aircraft_positions WHERE event_id::text = ANY(%s) "
                    "GROUP BY 1", (list(dups),))
        found = dict(cur.fetchall())
        check("doublons injectés dédupliqués", all(v == 1 for v in found.values()) and len(found) > 0,
              f"{len(dups)} doublons injectés, {len(found)} retrouvés, tous présents une seule fois")

    lates = [m for m in manifest if m.get("type") == "LATE"]
    if lates:
        ids = [m["event_id"] for m in lates]
        n_flagged = scalar(cur, "SELECT count(*) FROM aircraft_positions WHERE is_late AND event_id::text = ANY(%s)", (ids,))
        check("événement +10 min marqué en retard", n_flagged == len(ids), f"{n_flagged}/{len(ids)} marqués is_late")
        # Il ne doit contribuer à aucune fenêtre : il est écarté avant l'agrégat.
        leaked = 0
        for m in lates:
            ws = datetime.fromtimestamp(m["event_time_ms"] // 60000 * 60, tz=timezone.utc)
            # Fenêtre existante alors qu'aucune position « à l'heure » ne la justifie => fuite.
            leaked += scalar(cur, """
                SELECT count(*) FROM flight_metrics_1m f
                WHERE f.icao24 = %s AND f.window_start = %s AND NOT EXISTS (
                  SELECT 1 FROM aircraft_positions p WHERE p.icao24 = f.icao24 AND NOT p.is_late
                    AND p.event_time >= f.window_start AND p.event_time < f.window_end)""",
                             (m["icao24"], ws))
        check("événement en retard exclu des fenêtres", leaked == 0, f"{leaked} fenêtre(s) contaminée(s)")
    else:
        check("événement en retard observé", s["positions_late"] > 0, f"{s['positions_late']} positions is_late",
              blocking=False)

    invalid = [m for m in manifest if m.get("type") == "INVALID"]
    check("messages invalides routés en DLQ", s["dlq"] >= max(1, len(invalid)),
          f"{s['dlq']} en DLQ pour {len(invalid)} injectés", blocking=bool(invalid))

    cur.execute("SELECT DISTINCT alert_type FROM alerts")
    types = {r[0] for r in cur.fetchall()}
    expected = {m["kind"] for m in manifest if m.get("type") == "ANOMALY"}
    expected = {"ALTITUDE_EXCURSION" if k == "RAPID_DESCENT" else k for k in expected}
    if expected:
        check("alertes attendues présentes", expected <= types,
              f"attendues {sorted(expected)}, obtenues {sorted(types)}")
    else:
        check("au moins une alerte", bool(types), f"types : {sorted(types)}", blocking=False)

    check("micro-batches audités", s["batches"] > 0, f"{s['batches']} batches")
    check("fenêtres finalisées par le watermark", s["metric_windows_final"] > 0,
          f"{s['metric_windows_final']}/{s['metric_windows']} fenêtres finales", blocking=False)
    return checks


def export(cur, out_dir: Path, checks: list[dict]) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    queries = {
        "alerts": "SELECT * FROM alerts ORDER BY window_start",
        "dlq_by_reason": "SELECT error_reason, count(*) AS n FROM dlq_messages GROUP BY 1 ORDER BY 2 DESC",
        "batch_audit": "SELECT * FROM batch_audit ORDER BY processed_at",
        "query_progress": "SELECT * FROM query_progress ORDER BY recorded_at",
        "latency": """SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY
                        extract(epoch FROM processed_at - kafka_ts) * 1000) AS ingest_to_db_ms_p50_p95_p99
                      FROM aircraft_positions WHERE NOT is_late""",
    }
    for name, sql in queries.items():
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        with open(out_dir / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(cols)
            w.writerows(cur.fetchall())
    metrics = {"generated_at": datetime.now(timezone.utc).isoformat(), "counts": snapshot(cur), "checks": checks}
    cur.execute(queries["latency"])
    metrics["ingest_to_db_ms_p50_p95_p99"] = cur.fetchone()[0]
    path = out_dir / "metrics.json"
    path.write_text(json.dumps(metrics, indent=2, default=str), encoding="utf-8")
    return path


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", default=str(ROOT / "outputs" / "injections.jsonl"))
    p.add_argument("--export-dir", default=str(ROOT / "outputs"))
    p.add_argument("--settle-s", type=float, default=30.0,
                   help="ignore les injections plus récentes que N secondes (pas encore traitées)")
    p.add_argument("--snapshot-only", action="store_true", help="affiche seulement les compteurs (JSON)")
    a = p.parse_args(argv)
    load_dotenv()
    conn = connect()
    try:
        with conn.cursor() as cur:
            if a.snapshot_only:
                print(json.dumps(snapshot(cur)))
                return 0
            checks = run_checks(cur, read_manifest(a.manifest, a.settle_s))
            for c in checks:
                print(f"[{c['status']:4}] {c['check']:<42} {c['detail']}")
            path = export(cur, Path(a.export_dir), checks)
            print(f"métriques exportées : {path}")
    finally:
        conn.close()
    return 1 if any(c["status"] == "FAIL" for c in checks) else 0


if __name__ == "__main__":
    sys.exit(main())
