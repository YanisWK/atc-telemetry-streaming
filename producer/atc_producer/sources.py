"""Sources de messages : simulateur (défaut), rejeu d'un fichier JSONL, OpenSky (gratuit, anonyme).

Chaque source expose `next_batch(now_ms, elapsed_s) -> list[dict]` (messages au format telemetry v1).
"""
from __future__ import annotations

import json
import logging
import time
import urllib.request
from typing import Optional

from .simulator import SCHEMA_VERSION, FleetSimulator, make_event_id

log = logging.getLogger("atc_producer.sources")


class SimulatorSource:
    name = "sim"

    def __init__(self, sim: FleetSimulator, tick_s: float):
        self.sim, self.tick_s = sim, tick_s

    def next_batch(self, now_ms: int, elapsed_s: float) -> list[dict]:
        return self.sim.step(now_ms, self.tick_s)

    @property
    def events_log(self) -> list[dict]:
        return self.sim.events_log


class ReplaySource:
    """Rejoue un fichier JSONL enregistré (option --record du producteur).

    rebase_time=True  : décale les horodatages pour que le premier message soit « maintenant »
                        (nouveaux événements, nouveaux event_id).
    rebase_time=False : rejoue les messages tels quels (mêmes event_id) : utile pour montrer
                        l'idempotence de bout en bout. Attention, ils seront vus comme « en retard ».
    """
    name = "replay"

    def __init__(self, path: str, rebase_time: bool = True, speed: float = 1.0):
        with open(path, encoding="utf-8") as f:
            self.msgs = sorted((json.loads(line) for line in f if line.strip()),
                               key=lambda m: m["event_time_ms"])
        if not self.msgs:
            raise ValueError(f"fichier de rejeu vide : {path}")
        self.rebase_time, self.speed = rebase_time, max(speed, 1e-6)
        self.t0 = self.msgs[0]["event_time_ms"]
        self.pos = 0
        self.offset_ms: Optional[int] = None

    @property
    def exhausted(self) -> bool:
        return self.pos >= len(self.msgs)

    def next_batch(self, now_ms: int, elapsed_s: float) -> list[dict]:
        horizon = self.t0 + int(elapsed_s * 1000 * self.speed)  # temps « fichier » atteint
        if self.offset_ms is None:
            self.offset_ms = now_ms - self.t0 if self.rebase_time else 0
        out = []
        while self.pos < len(self.msgs) and self.msgs[self.pos]["event_time_ms"] <= horizon:
            m = dict(self.msgs[self.pos])
            self.pos += 1
            if self.rebase_time:
                m["event_time_ms"] += self.offset_ms
                m["event_id"] = make_event_id(m["icao24"], m["event_time_ms"])
            m["source"] = "replay"
            out.append(m)
        return out


class OpenSkySource:
    """API REST publique d'OpenSky en accès anonyme (aucune clé, quotas réduits : ~1 appel / 10 s).

    Usage non commercial / recherche. En cas d'erreur (quota, réseau), lève une exception :
    le producteur bascule alors sur le simulateur si --fallback-sim est actif.
    """
    name = "opensky"
    URL = "https://opensky-network.org/api/states/all?lamin={}&lomin={}&lamax={}&lomax={}"

    def __init__(self, bbox: tuple[float, float, float, float], poll_s: float = 15.0, timeout_s: float = 10.0):
        self.bbox, self.poll_s, self.timeout_s = bbox, max(poll_s, 10.0), timeout_s
        self._last_poll = 0.0
        self._seen: set[tuple[str, int]] = set()
        self._seq: dict[str, int] = {}

    def next_batch(self, now_ms: int, elapsed_s: float) -> list[dict]:
        if time.monotonic() - self._last_poll < self.poll_s:
            return []
        self._last_poll = time.monotonic()
        req = urllib.request.Request(self.URL.format(*self.bbox), headers={"User-Agent": "atc-telemetry-streaming/1.0"})
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
            payload = json.load(resp)
        out = []
        for s in payload.get("states") or []:
            msg = self.state_to_message(s)
            if msg is None:
                continue
            k = (msg["icao24"], msg["event_time_ms"])
            if k in self._seen:  # position non rafraîchie depuis le dernier appel
                continue
            self._seen.add(k)
            out.append(msg)
        if len(self._seen) > 200_000:
            self._seen.clear()
        return out

    def state_to_message(self, s: list) -> Optional[dict]:
        # Indices du vecteur d'état OpenSky : 0 icao24, 1 callsign, 3 time_position, 5 lon, 6 lat,
        # 7 baro_altitude (m), 8 on_ground, 9 velocity (m/s), 10 true_track, 11 vertical_rate (m/s), 14 squawk
        if s[3] is None or s[5] is None or s[6] is None or s[7] is None:
            return None
        icao24 = s[0].lower()
        t_ms = int(s[3]) * 1000
        seq = self._seq.get(icao24, 0)
        self._seq[icao24] = seq + 1
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": make_event_id(icao24, t_ms),
            "icao24": icao24,
            "callsign": (s[1] or "").strip() or None,
            "event_time_ms": t_ms,
            "lat": float(s[6]), "lon": float(s[5]),
            "altitude_ft": round(float(s[7]) * 3.28084, 0),
            "ground_speed_kt": round(float(s[9] or 0.0) * 1.943844, 1),
            "heading_deg": round(float(s[10] or 0.0) % 360, 1),
            "vertical_rate_fpm": round(float(s[11] or 0.0) * 196.8504, 0),
            "squawk": s[14] if s[14] else "2000",
            "on_ground": bool(s[8]),
            "source": "opensky",
            "seq": seq,
        }
