"""Pseudonymisation optionnelle (mode OpenSky = données réelles).

icao24 -> HMAC-SHA256(clé, icao24) tronqué à 6 caractères hexadécimaux : même format, donc schéma,
partitionnement et dédoublonnage inchangés ; sans la clé, on ne remonte pas à l'immatriculation.
L'indicatif (callsign) est supprimé. La clé vient de l'environnement (ATC_PSEUDO_KEY), jamais du code.
"""
from __future__ import annotations

import hashlib
import hmac

from .simulator import make_event_id


class Pseudonymizer:
    def __init__(self, key: str):
        if not key:
            raise ValueError("ATC_PSEUDO_KEY vide : impossible de pseudonymiser")
        self._key = key.encode("utf-8")

    def icao24(self, value: str) -> str:
        return hmac.new(self._key, value.encode("utf-8"), hashlib.sha256).hexdigest()[:6]

    def apply(self, msg: dict) -> dict:
        m = dict(msg)
        m["icao24"] = self.icao24(m["icao24"])
        m["callsign"] = None
        m["event_id"] = make_event_id(m["icao24"], m["event_time_ms"])
        return m
