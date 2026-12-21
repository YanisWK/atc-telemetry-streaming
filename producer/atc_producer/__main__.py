"""Producteur de télémétrie ATC -> Kafka.

Exemples :
  python -m atc_producer                                  # simulateur, Kafka localhost:9092
  python -m atc_producer --dry-run --duration 5           # affiche les messages sans Kafka
  python -m atc_producer --source replay --replay-file data/sample_replay.jsonl
  python -m atc_producer --source opensky --fallback-sim  # OpenSky anonyme, repli simulateur
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time
from collections import Counter

from .injector import Injector
from .privacy import Pseudonymizer
from .simulator import DEMO_SCHEDULE, FleetSimulator
from .sources import OpenSkySource, ReplaySource, SimulatorSource

log = logging.getLogger("atc_producer")


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="atc_producer", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=env("TOPIC_RAW", "atc.telemetry.raw"))
    p.add_argument("--source", choices=["sim", "replay", "opensky"], default=env("PRODUCER_SOURCE", "sim"))
    p.add_argument("--aircraft", type=int, default=int(env("SIM_AIRCRAFT", "25")))
    p.add_argument("--seed", type=int, default=int(env("SIM_SEED", "42")))
    p.add_argument("--tick", type=float, default=float(env("SIM_TICK_S", "1.0")), help="secondes entre deux messages par avion")
    p.add_argument("--no-demo-schedule", action="store_true", help="désactive le scénario d'anomalies programmées")
    p.add_argument("--random-anomaly-rate", type=float, default=float(env("SIM_RANDOM_ANOMALY_RATE", "0.0003")))
    p.add_argument("--duplicate-rate", type=float, default=float(env("INJECT_DUPLICATE_RATE", "0.02")))
    p.add_argument("--invalid-rate", type=float, default=float(env("INJECT_INVALID_RATE", "0.005")))
    p.add_argument("--late-after", type=float, default=float(env("INJECT_LATE_AFTER_S", "45")),
                   help="secondes avant l'injection de l'événement en retard (<0 : désactivé)")
    p.add_argument("--late-minutes", type=float, default=float(env("INJECT_LATE_MINUTES", "10")))
    p.add_argument("--late-every", type=float, default=float(env("INJECT_LATE_EVERY_S", "0")),
                   help="répète l'injection tardive toutes les N secondes (0 : une seule fois)")
    p.add_argument("--duration", type=float, default=float(env("PRODUCER_DURATION_S", "0")), help="0 = infini")
    p.add_argument("--replay-file", default=env("REPLAY_FILE", "data/sample_replay.jsonl"))
    p.add_argument("--replay-keep-time", action="store_true", help="rejoue sans recaler les horodatages")
    p.add_argument("--replay-speed", type=float, default=1.0)
    p.add_argument("--opensky-bbox", default=env("OPENSKY_BBOX", "47.5,0.5,50.0,4.5"), help="lamin,lomin,lamax,lomax")
    p.add_argument("--fallback-sim", action="store_true", help="bascule sur le simulateur si OpenSky échoue")
    p.add_argument("--pseudonymize", action="store_true", default=env("PSEUDONYMIZE", "0") == "1",
                   help="icao24 -> HMAC(ATC_PSEUDO_KEY), callsign supprimé (recommandé avec --source opensky)")
    p.add_argument("--manifest", default=env("INJECTION_MANIFEST", ""), help="JSONL des injections (vérité terrain)")
    p.add_argument("--record", default="", help="enregistre les messages valides émis en JSONL (pour rejeu)")
    p.add_argument("--dry-run", action="store_true", help="n'envoie rien à Kafka, affiche sur stdout")
    return p.parse_args(argv)


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str):
        from confluent_kafka import Producer  # import tardif : --dry-run et tests sans Kafka
        self.topic = topic
        self.errors = 0
        self.p = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,   # pas de doublon dû aux retries réseau du producteur
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
            "client.id": "atc-telemetry-producer",
        })

    def _cb(self, err, _msg):
        if err is not None:
            self.errors += 1
            log.error("échec de livraison : %s", err)

    def send(self, key, value: bytes, source: str) -> None:
        while True:
            try:
                self.p.produce(self.topic, key=key.encode() if key else None, value=value,
                               headers=[("schema_version", b"1"), ("source", source.encode())],
                               on_delivery=self._cb)
                break
            except BufferError:
                self.p.poll(0.5)
        self.p.poll(0)

    def close(self) -> None:
        remaining = self.p.flush(15)
        if remaining:
            log.error("%d messages non livrés à l'arrêt", remaining)


class StdoutSink:
    def send(self, key, value: bytes, source: str) -> None:
        sys.stdout.write(f"{key}\t{value.decode('utf-8', 'replace')}\n")

    def close(self) -> None:
        sys.stdout.flush()


def build_source(a: argparse.Namespace):
    sim = FleetSimulator(n_aircraft=a.aircraft, seed=a.seed, random_anomaly_rate=a.random_anomaly_rate,
                         schedule=[] if a.no_demo_schedule else list(DEMO_SCHEDULE))
    if a.source == "replay":
        return ReplaySource(a.replay_file, rebase_time=not a.replay_keep_time, speed=a.replay_speed), sim
    if a.source == "opensky":
        bbox = tuple(float(x) for x in a.opensky_bbox.split(","))
        return OpenSkySource(bbox), sim
    return SimulatorSource(sim, a.tick), sim


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    a = parse_args(argv)
    source, sim = build_source(a)
    manifest = open(a.manifest, "a", encoding="utf-8") if a.manifest else None
    record = open(a.record, "w", encoding="utf-8") if a.record else None
    injector = Injector(duplicate_rate=a.duplicate_rate, invalid_rate=a.invalid_rate,
                        late_after_s=a.late_after if a.late_after >= 0 else None,
                        late_minutes=a.late_minutes, late_every_s=a.late_every, manifest=manifest)
    pseudo = Pseudonymizer(os.environ.get("ATC_PSEUDO_KEY", "")) if a.pseudonymize else None
    sink = StdoutSink() if a.dry_run else KafkaSink(a.bootstrap, a.topic)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    counts: Counter = Counter()
    logged_anomalies = 0
    start = time.monotonic()
    log.info("démarrage : source=%s topic=%s bootstrap=%s", source.name, a.topic, a.bootstrap)
    try:
        while not stop["flag"]:
            elapsed = time.monotonic() - start
            if a.duration and elapsed >= a.duration:
                break
            now_ms = int(time.time() * 1000)
            try:
                batch = source.next_batch(now_ms, elapsed)
            except Exception as exc:  # quota OpenSky, réseau, etc.
                if isinstance(source, OpenSkySource) and a.fallback_sim:
                    log.warning("OpenSky indisponible (%s) : bascule sur le simulateur", exc)
                    source = SimulatorSource(sim, a.tick)
                    continue
                raise
            if pseudo:
                batch = [pseudo.apply(m) for m in batch]
            if isinstance(source, ReplaySource) and source.exhausted and not batch:
                log.info("fichier de rejeu terminé")
                break

            for rec in injector.process(batch, elapsed, now_ms):
                sink.send(rec.key, rec.value, source.name)
                counts[rec.kind] += 1
            if record:
                for m in batch:
                    record.write(json.dumps(m, separators=(",", ":")) + "\n")

            # Journalise les anomalies déclenchées par le simulateur (vérité terrain des alertes).
            ev = getattr(source, "events_log", [])
            for e in ev[logged_anomalies:]:
                log.warning("anomalie injectée : %s", e)
                if manifest:
                    manifest.write(json.dumps({**e, "emitted_at_ms": now_ms}) + "\n")
                    manifest.flush()
            logged_anomalies = len(ev)

            if int(elapsed) % 10 == 0 and int(elapsed) != counts.get("_last_report", -1):
                counts["_last_report"] = int(elapsed)
                log.info("t=%3ds émis=%s", int(elapsed), {k: v for k, v in counts.items() if not k.startswith("_")})
            time.sleep(max(0.0, a.tick - ((time.monotonic() - start) - elapsed)))
    finally:
        sink.close()
        for f in (manifest, record):
            if f:
                f.close()
        log.info("arrêt : %s", {k: v for k, v in counts.items() if not k.startswith("_")})
    return 0


if __name__ == "__main__":
    sys.exit(main())
