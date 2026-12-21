"""Injection contrôlée de défauts : doublons, événement en retard, messages invalides.

Chaque injection est consignée dans un manifeste JSONL (vérité terrain), que
scripts/validate_pipeline.py compare ensuite au contenu de la base.
"""
from __future__ import annotations

import json
import random
from dataclasses import dataclass
from typing import IO, Optional

from .simulator import make_event_id

# Variantes invalides et raison attendue dans la DLQ (cf. spark/atc_stream/transforms.py).
INVALID_VARIANTS = {
    "truncated_json": "MALFORMED_JSON",
    "missing_lat": "MISSING_OR_INVALID_TYPE:lat",
    "lat_out_of_range": "OUT_OF_RANGE:lat",
    "bad_squawk": "INVALID_SQUAWK",
    "bad_icao24": "INVALID_ICAO24",
    "altitude_as_text": "MISSING_OR_INVALID_TYPE:altitude_ft",
    "wrong_schema_version": "UNSUPPORTED_SCHEMA_VERSION",
}


@dataclass
class OutRecord:
    key: Optional[str]
    value: bytes
    kind: str                      # NORMAL | DUPLICATE | LATE | INVALID
    event_id: Optional[str] = None


def encode(msg: dict) -> bytes:
    return json.dumps(msg, separators=(",", ":")).encode("utf-8")


def make_invalid(msg: dict, variant: str) -> tuple[Optional[str], bytes]:
    m = dict(msg)
    key: Optional[str] = m["icao24"]
    if variant == "truncated_json":
        raw = encode(m)
        return key, raw[: len(raw) // 2]  # coupe au milieu : JSON illisible ET champs requis perdus
    if variant == "missing_lat":
        m.pop("lat")
    elif variant == "lat_out_of_range":
        m["lat"] = 123.4
    elif variant == "bad_squawk":
        m["squawk"] = "7A00"
    elif variant == "bad_icao24":
        m["icao24"] = "ZZZ999"
        key = "ZZZ999"
    elif variant == "altitude_as_text":
        m["altitude_ft"] = "high"
    elif variant == "wrong_schema_version":
        m["schema_version"] = 99
    else:
        raise ValueError(variant)
    return key, encode(m)


class Injector:
    def __init__(self, seed: int = 7, duplicate_rate: float = 0.02, invalid_rate: float = 0.005,
                 late_after_s: Optional[float] = 45.0, late_minutes: float = 10.0,
                 late_every_s: float = 0.0, manifest: Optional[IO[str]] = None):
        self.rng = random.Random(seed)
        self.duplicate_rate = duplicate_rate
        self.invalid_rate = invalid_rate
        self.next_late_at = late_after_s
        self.late_minutes = late_minutes
        self.late_every_s = late_every_s
        self.manifest = manifest
        self._dup_queue: list[tuple[float, OutRecord]] = []
        self._variants = sorted(INVALID_VARIANTS)
        self._variant_idx = 0

    def _log(self, kind: str, now_ms: int, **fields) -> None:
        if self.manifest:
            self.manifest.write(json.dumps({"type": kind, "emitted_at_ms": now_ms, **fields}) + "\n")
            self.manifest.flush()

    def process(self, messages: list[dict], elapsed_s: float, now_ms: int) -> list[OutRecord]:
        out: list[OutRecord] = []

        # 1) doublons programmés aux ticks précédents (renvoi à l'identique, octet pour octet)
        due = [r for t, r in self._dup_queue if t <= elapsed_s]
        self._dup_queue = [(t, r) for t, r in self._dup_queue if t > elapsed_s]
        out.extend(due)

        for msg in messages:
            rec = OutRecord(msg["icao24"], encode(msg), "NORMAL", msg["event_id"])
            out.append(rec)
            if self.rng.random() < self.duplicate_rate:
                dup = OutRecord(rec.key, rec.value, "DUPLICATE", rec.event_id)
                self._dup_queue.append((elapsed_s + self.rng.randint(0, 3), dup))
                self._log("DUPLICATE", now_ms, event_id=rec.event_id, icao24=rec.key)
            if self.rng.random() < self.invalid_rate:
                variant = self._variants[self._variant_idx % len(self._variants)]
                self._variant_idx += 1  # rotation : toutes les variantes finissent par apparaître
                key, value = make_invalid(msg, variant)
                out.append(OutRecord(key, value, "INVALID"))
                self._log("INVALID", now_ms, variant=variant, expected_reason=INVALID_VARIANTS[variant],
                          icao24=msg["icao24"])

        # 2) événement en retard : même avion, event_time recule de late_minutes, émis maintenant
        if self.next_late_at is not None and elapsed_s >= self.next_late_at and messages:
            base = dict(messages[min(4, len(messages) - 1)])
            base["event_time_ms"] = int(base["event_time_ms"] - self.late_minutes * 60_000)
            base["event_id"] = make_event_id(base["icao24"], base["event_time_ms"])
            out.append(OutRecord(base["icao24"], encode(base), "LATE", base["event_id"]))
            self._log("LATE", now_ms, event_id=base["event_id"], icao24=base["icao24"],
                      event_time_ms=base["event_time_ms"], lateness_min=self.late_minutes)
            self.next_late_at = elapsed_s + self.late_every_s if self.late_every_s > 0 else None

        return out
