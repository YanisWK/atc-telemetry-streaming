"""Configuration du job, lue uniquement depuis l'environnement (aucun secret dans le code)."""
from __future__ import annotations

import os
import uuid
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Config:
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9092"))
    topic_raw: str = field(default_factory=lambda: _env("TOPIC_RAW", "atc.telemetry.raw"))
    topic_dlq: str = field(default_factory=lambda: _env("TOPIC_DLQ", "atc.telemetry.dlq"))
    topic_alerts: str = field(default_factory=lambda: _env("TOPIC_ALERTS", "atc.alerts"))
    starting_offsets: str = field(default_factory=lambda: _env("STARTING_OFFSETS", "earliest"))
    max_offsets_per_trigger: int = field(default_factory=lambda: int(_env("MAX_OFFSETS_PER_TRIGGER", "20000")))

    pg_host: str = field(default_factory=lambda: _env("PG_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("PG_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: _env("PG_DB", "atc"))
    pg_user: str = field(default_factory=lambda: _env("PG_USER", "atc"))
    pg_password: str = field(default_factory=lambda: os.environ["PG_PASSWORD"], repr=False)

    checkpoint_dir: str = field(default_factory=lambda: _env("CHECKPOINT_DIR", "./checkpoints"))
    trigger_mode: str = field(default_factory=lambda: _env("TRIGGER_MODE", "processing"))  # processing | available_now
    trigger_interval: str = field(default_factory=lambda: _env("TRIGGER_INTERVAL", "5 seconds"))
    # Retard autorisé : sert À LA FOIS de watermark (borne de l'état) et de seuil « is_late ».
    allowed_lateness_s: int = field(default_factory=lambda: int(_env("ALLOWED_LATENESS_S", "300")))
    window_duration: str = field(default_factory=lambda: _env("WINDOW_DURATION", "1 minute"))
    max_future_skew_s: int = field(default_factory=lambda: int(_env("MAX_FUTURE_SKEW_S", "300")))
    alt_delta_threshold_ft: float = field(default_factory=lambda: float(_env("ALERT_ALT_DELTA_FT", "3000")))
    vrate_threshold_fpm: float = field(default_factory=lambda: float(_env("ALERT_VRATE_FPM", "6000")))
    run_seconds: int = field(default_factory=lambda: int(_env("RUN_SECONDS", "0")))  # 0 = infini
    run_id: str = field(default_factory=lambda: _env("RUN_ID", uuid.uuid4().hex[:12]))

    @property
    def pg_params(self) -> dict:
        return dict(host=self.pg_host, port=self.pg_port, dbname=self.pg_db,
                    user=self.pg_user, password=self.pg_password, connect_timeout=10)
