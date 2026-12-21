-- Schéma cible ATC. Idempotent : peut être rejoué sans erreur.
-- Fonctionne avec TimescaleDB (docker compose) ET avec PostgreSQL seul (Colab) :
-- les fonctions Timescale ne sont appelées que si l'extension est disponible.

DO $$ BEGIN
  CREATE EXTENSION IF NOT EXISTS timescaledb;
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'TimescaleDB indisponible : tables PostgreSQL classiques';
END $$;

-- 1) Positions validées (1 ligne par event_id). Clé (event_id, event_time) : l'écriture
--    ON CONFLICT DO NOTHING absorbe doublons producteur et rejeux Spark.
CREATE TABLE IF NOT EXISTS aircraft_positions (
  event_id          UUID             NOT NULL,
  event_time        TIMESTAMPTZ      NOT NULL,
  icao24            CHAR(6)          NOT NULL,
  callsign          VARCHAR(8),
  lat               DOUBLE PRECISION NOT NULL,
  lon               DOUBLE PRECISION NOT NULL,
  altitude_ft       REAL             NOT NULL,
  ground_speed_kt   REAL             NOT NULL,
  heading_deg       REAL             NOT NULL,
  vertical_rate_fpm REAL             NOT NULL,
  squawk            CHAR(4)          NOT NULL,
  on_ground         BOOLEAN          NOT NULL DEFAULT FALSE,
  is_emergency      BOOLEAN          NOT NULL DEFAULT FALSE,
  is_late           BOOLEAN          NOT NULL DEFAULT FALSE,   -- (horodatage Kafka - event_time) > retard autorisé
  ingest_lag_ms     BIGINT,
  source            VARCHAR(16),
  seq               BIGINT,
  kafka_partition   INT              NOT NULL,
  kafka_offset      BIGINT           NOT NULL,
  kafka_ts          TIMESTAMPTZ      NOT NULL,
  processed_at      TIMESTAMPTZ      NOT NULL DEFAULT now(),
  PRIMARY KEY (event_id, event_time)
);
CREATE INDEX IF NOT EXISTS ix_positions_icao_time ON aircraft_positions (icao24, event_time DESC);
CREATE INDEX IF NOT EXISTS ix_positions_time ON aircraft_positions (event_time DESC);

-- 2) Agrégats par avion et fenêtre tumbling d'1 minute (event time). Upsert : en mode « update »
--    Spark réémet l'état complet de la fenêtre, on écrase donc la ligne : rejouer = même résultat.
CREATE TABLE IF NOT EXISTS flight_metrics_1m (
  icao24              CHAR(6)      NOT NULL,
  window_start        TIMESTAMPTZ  NOT NULL,
  window_end          TIMESTAMPTZ  NOT NULL,
  callsign            VARCHAR(8),
  n_msgs              BIGINT       NOT NULL,
  min_alt_ft          REAL,
  max_alt_ft          REAL,
  alt_delta_ft        REAL,
  max_abs_vrate_fpm   REAL,
  max_ground_speed_kt REAL,
  emergency_squawks   TEXT[]       NOT NULL DEFAULT '{}',
  first_event_time    TIMESTAMPTZ,
  last_event_time     TIMESTAMPTZ,
  updated_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
  PRIMARY KEY (icao24, window_start)
);

-- 3) Alertes. alert_id = hash(icao24 | type | window_start) : déterministe, donc idempotent.
CREATE TABLE IF NOT EXISTS alerts (
  alert_id          VARCHAR(64)  PRIMARY KEY,
  icao24            CHAR(6)      NOT NULL,
  callsign          VARCHAR(8),
  alert_type        VARCHAR(32)  NOT NULL,   -- SQUAWK_7500 | SQUAWK_7600 | SQUAWK_7700 | ALTITUDE_EXCURSION
  severity          VARCHAR(16)  NOT NULL,   -- CRITICAL | HIGH
  window_start      TIMESTAMPTZ  NOT NULL,
  window_end        TIMESTAMPTZ  NOT NULL,
  details           JSONB        NOT NULL DEFAULT '{}'::jsonb,
  first_detected_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
  last_updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
  acknowledged      BOOLEAN      NOT NULL DEFAULT FALSE,
  acknowledged_at   TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_alerts_window ON alerts (window_start DESC);
CREATE INDEX IF NOT EXISTS ix_alerts_open ON alerts (acknowledged, severity);

-- 4) Dead-letter queue (copie interrogeable du topic atc.telemetry.dlq).
--    Clé = coordonnées Kafka d'origine : un message invalide n'est stocké qu'une fois.
CREATE TABLE IF NOT EXISTS dlq_messages (
  source_topic     VARCHAR(128) NOT NULL,
  source_partition INT          NOT NULL,
  source_offset    BIGINT       NOT NULL,
  kafka_key        TEXT,
  kafka_ts         TIMESTAMPTZ,
  error_reason     VARCHAR(64)  NOT NULL,
  raw_value        TEXT,
  detected_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
  PRIMARY KEY (source_topic, source_partition, source_offset)
);
CREATE INDEX IF NOT EXISTS ix_dlq_detected ON dlq_messages (detected_at DESC);

-- 5) Audit des micro-batches (une ligne par exécution d'un batch : un rejeu après panne
--    réapparaît avec le même batch_id et un autre run_id).
CREATE TABLE IF NOT EXISTS batch_audit (
  run_id       VARCHAR(64) NOT NULL,
  query_name   VARCHAR(64) NOT NULL,
  batch_id     BIGINT      NOT NULL,
  n_input      BIGINT      NOT NULL,
  n_valid      BIGINT      NOT NULL DEFAULT 0,
  n_invalid    BIGINT      NOT NULL DEFAULT 0,
  n_late       BIGINT      NOT NULL DEFAULT 0,
  n_written    BIGINT      NOT NULL DEFAULT 0,
  n_alerts     BIGINT      NOT NULL DEFAULT 0,
  duration_ms  BIGINT,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, query_name, batch_id)
);

-- 6) Progression des requêtes Spark (StreamingQueryListener) : débit, watermark, lignes rejetées.
CREATE TABLE IF NOT EXISTS query_progress (
  run_id                VARCHAR(64) NOT NULL,
  query_name            VARCHAR(64) NOT NULL,
  batch_id              BIGINT      NOT NULL,
  num_input_rows        BIGINT,
  input_rows_per_sec    DOUBLE PRECISION,
  processed_rows_per_sec DOUBLE PRECISION,
  trigger_ms            BIGINT,
  watermark             TIMESTAMPTZ,
  rows_dropped_by_watermark BIGINT,
  state_rows            BIGINT,
  recorded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, query_name, batch_id)
);

-- Hypertables + rétention (minimisation des données) si TimescaleDB est présent.
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
    PERFORM create_hypertable('aircraft_positions', 'event_time',
                              chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE, migrate_data => TRUE);
    PERFORM create_hypertable('flight_metrics_1m', 'window_start',
                              chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE, migrate_data => TRUE);
    PERFORM add_retention_policy('aircraft_positions', INTERVAL '7 days', if_not_exists => TRUE);
    PERFORM add_retention_policy('flight_metrics_1m', INTERVAL '30 days', if_not_exists => TRUE);
  END IF;
END $$;

-- Watermark courant de la requête d'agrégation : une fenêtre est « finale » quand
-- window_end <= watermark (Spark ne la modifiera plus).
CREATE OR REPLACE VIEW v_current_watermark AS
SELECT watermark
FROM query_progress
WHERE query_name = 'metrics_alerts' AND watermark IS NOT NULL
ORDER BY recorded_at DESC
LIMIT 1;

CREATE OR REPLACE VIEW v_flight_metrics_status AS
SELECT m.*,
       (w.watermark IS NOT NULL AND m.window_end <= w.watermark) AS is_final
FROM flight_metrics_1m m
LEFT JOIN v_current_watermark w ON TRUE;

-- Dernière position connue de chaque avion (hors événements en retard).
CREATE OR REPLACE VIEW v_latest_positions AS
SELECT DISTINCT ON (icao24) *
FROM aircraft_positions
WHERE NOT is_late
ORDER BY icao24, event_time DESC;
