"""Simulateur de flotte : avions fictifs autour d'un point, 1 message par avion et par tick.

Aucune donnée réelle : les icao24 sont tirés dans un bloc fictif, les indicatifs sont « SIMxxx ».
Le simulateur est déterministe à graine fixe : même graine + mêmes instants => mêmes messages.
"""
from __future__ import annotations

import math
import random
import uuid
from dataclasses import dataclass, field
from typing import Optional

SCHEMA_VERSION = 1
EMERGENCY_SQUAWKS = ("7500", "7600", "7700")
# Espace de noms fixe pour les UUIDv5 : un même (icao24, event_time_ms) donne toujours le même event_id.
EVENT_NAMESPACE = uuid.UUID("6f1c2a52-5d1e-4c7e-9a7e-1c0a7e1e2026")
NM_PER_DEG_LAT = 60.0


def make_event_id(icao24: str, event_time_ms: int) -> str:
    return str(uuid.uuid5(EVENT_NAMESPACE, f"{icao24}:{event_time_ms}"))


@dataclass
class Aircraft:
    icao24: str
    callsign: str
    lat: float
    lon: float
    altitude_ft: float
    ground_speed_kt: float
    heading_deg: float
    squawk: str
    target_alt_ft: float
    vertical_rate_fpm: float = 0.0
    seq: int = 0
    anomaly: Optional[str] = None
    anomaly_until_s: float = 0.0
    normal_squawk: str = ""

    def __post_init__(self) -> None:
        self.normal_squawk = self.normal_squawk or self.squawk


@dataclass
class ScheduledAnomaly:
    at_s: float          # secondes depuis le début de la simulation
    aircraft_index: int
    kind: str            # SQUAWK_7500 | SQUAWK_7600 | SQUAWK_7700 | RAPID_DESCENT
    duration_s: float


# Scénario de démonstration reproductible : chaque type d'alerte apparaît dans les 2 premières minutes.
DEMO_SCHEDULE = [
    ScheduledAnomaly(at_s=20, aircraft_index=0, kind="SQUAWK_7700", duration_s=60),
    ScheduledAnomaly(at_s=35, aircraft_index=1, kind="RAPID_DESCENT", duration_s=25),
    ScheduledAnomaly(at_s=60, aircraft_index=2, kind="SQUAWK_7600", duration_s=45),
    ScheduledAnomaly(at_s=90, aircraft_index=3, kind="SQUAWK_7500", duration_s=30),
]


@dataclass
class FleetSimulator:
    n_aircraft: int = 25
    seed: int = 42
    center: tuple[float, float] = (48.85, 2.35)   # région parisienne
    radius_deg: float = 1.5
    random_anomaly_rate: float = 0.0003           # probabilité par avion et par seconde
    schedule: list[ScheduledAnomaly] = field(default_factory=lambda: list(DEMO_SCHEDULE))
    source: str = "sim"

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self.fleet: list[Aircraft] = [self._new_aircraft(i) for i in range(self.n_aircraft)]
        self.elapsed_s = 0.0
        self._pending = sorted(self.schedule, key=lambda a: a.at_s)
        self.events_log: list[dict] = []  # anomalies déclenchées (vérité terrain pour la validation)

    # ------------------------------------------------------------------ construction
    def _new_aircraft(self, i: int) -> Aircraft:
        r = self.rng
        alt = r.choice([r.uniform(3000, 12000), r.uniform(24000, 39000)])
        squawk = self._random_normal_squawk()
        return Aircraft(
            icao24=f"{0xA1B000 + i * 7 + r.randint(0, 6):06x}",  # bloc fictif
            callsign=f"SIM{100 + i:03d}",
            lat=self.center[0] + r.uniform(-self.radius_deg, self.radius_deg) * 0.7,
            lon=self.center[1] + r.uniform(-self.radius_deg, self.radius_deg),
            altitude_ft=round(alt, -2),
            ground_speed_kt=r.uniform(220, 300) if alt < 15000 else r.uniform(400, 480),
            heading_deg=r.uniform(0, 360),
            squawk=squawk,
            target_alt_ft=round(alt, -2),
        )

    def _random_normal_squawk(self) -> str:
        while True:
            code = "".join(str(self.rng.randint(0, 7)) for _ in range(4))
            if code not in EMERGENCY_SQUAWKS and code != "0000":
                return code

    # ------------------------------------------------------------------ anomalies
    def _start_anomaly(self, ac: Aircraft, kind: str, duration_s: float) -> None:
        ac.anomaly, ac.anomaly_until_s = kind, self.elapsed_s + duration_s
        if kind.startswith("SQUAWK_"):
            ac.squawk = kind.split("_")[1]
        elif kind == "RAPID_DESCENT":
            ac.vertical_rate_fpm = -8000.0
            ac.target_alt_ft = max(2000.0, ac.altitude_ft - 9000.0)
        self.events_log.append({"type": "ANOMALY", "kind": kind, "icao24": ac.icao24,
                                "callsign": ac.callsign, "at_s": round(self.elapsed_s, 1),
                                "duration_s": duration_s})

    def _end_anomaly(self, ac: Aircraft) -> None:
        if ac.anomaly and ac.anomaly.startswith("SQUAWK_"):
            ac.squawk = ac.normal_squawk
        if ac.anomaly == "RAPID_DESCENT":
            ac.target_alt_ft = round(ac.altitude_ft, -2)
            ac.vertical_rate_fpm = 0.0
        ac.anomaly = None

    def _maybe_trigger(self, dt_s: float) -> None:
        while self._pending and self._pending[0].at_s <= self.elapsed_s:
            a = self._pending.pop(0)
            if a.aircraft_index < len(self.fleet):
                self._start_anomaly(self.fleet[a.aircraft_index], a.kind, a.duration_s)
        for ac in self.fleet:
            if ac.anomaly and self.elapsed_s >= ac.anomaly_until_s:
                self._end_anomaly(ac)
            elif not ac.anomaly and self.rng.random() < self.random_anomaly_rate * dt_s:
                kind = self.rng.choice(["SQUAWK_7700", "SQUAWK_7600", "RAPID_DESCENT"])
                self._start_anomaly(ac, kind, self.rng.uniform(20, 60))

    # ------------------------------------------------------------------ physique simplifiée
    def _move(self, ac: Aircraft, dt_s: float) -> None:
        r = self.rng
        # Reste dans la zone : virage progressif vers le centre si on s'éloigne trop.
        d_lat, d_lon = self.center[0] - ac.lat, self.center[1] - ac.lon
        if math.hypot(d_lat, d_lon) > self.radius_deg:
            to_center = math.degrees(math.atan2(d_lon, d_lat)) % 360
            diff = (to_center - ac.heading_deg + 540) % 360 - 180
            ac.heading_deg = (ac.heading_deg + max(-3.0, min(3.0, diff)) * dt_s) % 360
        else:
            ac.heading_deg = (ac.heading_deg + r.uniform(-1.5, 1.5) * dt_s) % 360

        dist_nm = ac.ground_speed_kt * dt_s / 3600.0
        ac.lat += dist_nm * math.cos(math.radians(ac.heading_deg)) / NM_PER_DEG_LAT
        ac.lon += dist_nm * math.sin(math.radians(ac.heading_deg)) / (
            NM_PER_DEG_LAT * max(0.2, math.cos(math.radians(ac.lat))))

        if ac.anomaly != "RAPID_DESCENT":
            if r.random() < 0.002 * dt_s:  # changement de niveau occasionnel, taux nominal
                ac.target_alt_ft = round(min(39000, max(3000, ac.altitude_ft + r.choice([-4000, -2000, 2000, 4000]))), -2)
            gap = ac.target_alt_ft - ac.altitude_ft
            ac.vertical_rate_fpm = 0.0 if abs(gap) < 50 else math.copysign(min(1800.0, abs(gap) * 60 / max(dt_s, 1)), gap)
        ac.altitude_ft = max(ac.target_alt_ft if ac.anomaly == "RAPID_DESCENT" else -1000,
                             ac.altitude_ft + ac.vertical_rate_fpm * dt_s / 60.0)
        if ac.anomaly == "RAPID_DESCENT" and ac.altitude_ft <= ac.target_alt_ft:
            ac.vertical_rate_fpm = 0.0
        ac.ground_speed_kt = max(140.0, ac.ground_speed_kt + r.uniform(-2, 2) * dt_s)

    # ------------------------------------------------------------------ API
    def to_message(self, ac: Aircraft, event_time_ms: int) -> dict:
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": make_event_id(ac.icao24, event_time_ms),
            "icao24": ac.icao24,
            "callsign": ac.callsign,
            "event_time_ms": event_time_ms,
            "lat": round(ac.lat, 5),
            "lon": round(ac.lon, 5),
            "altitude_ft": round(ac.altitude_ft, 0),
            "ground_speed_kt": round(ac.ground_speed_kt, 1),
            "heading_deg": round(ac.heading_deg % 360, 1),
            "vertical_rate_fpm": round(ac.vertical_rate_fpm, 0),
            "squawk": ac.squawk,
            "on_ground": False,
            "source": self.source,
            "seq": ac.seq,
        }

    def step(self, now_ms: int, dt_s: float = 1.0) -> list[dict]:
        """Avance la simulation de dt_s et renvoie un message par avion horodaté now_ms."""
        self._maybe_trigger(dt_s)
        out = []
        for i, ac in enumerate(self.fleet):
            self._move(ac, dt_s)
            # Décalage fixe par avion : les transpondeurs ne sont pas synchronisés.
            out.append(self.to_message(ac, now_ms - (i * 37) % 500))
            ac.seq += 1
        self.elapsed_s += dt_s
        return out
