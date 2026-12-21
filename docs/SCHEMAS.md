# Schémas : messages, topics, tables

## 1. Message de télémétrie (`atc.telemetry.raw`, version 1)

Format : JSON UTF-8, une valeur Kafka = un état d'avion. Schéma formel : [`schemas/telemetry_v1.schema.json`](../schemas/telemetry_v1.schema.json).

| Champ | Type | Obligatoire | Contrainte | Rôle |
|---|---|---|---|---|
| `schema_version` | int | oui | `= 1` | évolution du schéma (autre valeur → DLQ) |
| `event_id` | string (UUID) | oui | UUIDv5(`icao24:event_time_ms`) | **clé de déduplication**, déterministe |
| `icao24` | string | oui | `^[0-9a-f]{6}$` | identifiant transpondeur, **clé Kafka** |
| `callsign` | string \| null | non | ≤ 8 car. | indicatif de vol |
| `event_time_ms` | long | oui | epoch UTC ms | **event time** (mesure à bord) |
| `lat`, `lon` | double | oui | [-90, 90], [-180, 180] | position |
| `altitude_ft` | double | oui | [-2000, 60000] | altitude barométrique |
| `ground_speed_kt` | double | oui | [0, 1000] | vitesse sol |
| `heading_deg` | double | oui | [0, 360] | cap |
| `vertical_rate_fpm` | double | oui | [-20000, 20000] | taux de montée/descente |
| `squawk` | string | oui | `^[0-7]{4}$` (octal) | code transpondeur ; 7500/7600/7700 = urgence |
| `on_ground` | bool | non | défaut `false` | |
| `source` | string | non | `sim` \| `replay` \| `opensky` | provenance |
| `seq` | long | non | ≥ 0 | compteur par avion (diagnostic trous/désordre) |

Exemple :

```json
{"schema_version":1,"event_id":"9ec66961-4493-5fce-a0ca-3c9f72ffa9f8","icao24":"a1b005","callsign":"SIM100",
 "event_time_ms":1797862749131,"lat":49.35744,"lon":2.48666,"altitude_ft":24400.0,"ground_speed_kt":447.8,
 "heading_deg":10.2,"vertical_rate_fpm":0.0,"squawk":"3321","on_ground":false,"source":"sim","seq":0}
```

En-têtes Kafka : `schema_version`, `source`. Taille mesurée : ~320 octets par message.

### Règles de validation (Spark, dans l'ordre ; la première qui échoue donne `error_reason`)

`EMPTY_PAYLOAD` → `MALFORMED_JSON` → `UNSUPPORTED_SCHEMA_VERSION` → `MISSING_OR_INVALID_TYPE:<champ>` →
`INVALID_EVENT_ID` → `INVALID_ICAO24` → `INVALID_SQUAWK` → `OUT_OF_RANGE:<champ>` → `KEY_MISMATCH`
(clé Kafka ≠ `icao24`) → `EVENT_TIME_IN_FUTURE` (> 5 min après l'horodatage Kafka).

## 2. Topics Kafka

| Topic | Partitions | Clé | Horodatage | Rétention | Contenu |
|---|---|---|---|---|---|
| `atc.telemetry.raw` | 6 | `icao24` | **LogAppendTime** (broker) | 7 j | télémétrie brute (valide ou non) |
| `atc.telemetry.dlq` | 1 | clé d'origine | CreateTime | 30 j | enveloppe `{error_reason, source_topic, partition, offset, kafka_ts, raw_value, batch_id}` |
| `atc.alerts` | 3 | `icao24` | CreateTime | 30 j | alertes JSON (`alert_id`, type, sévérité, fenêtre, détails) |

**Partitionnement par `icao24`** : tous les messages d'un même avion vont dans la même partition, dans l'ordre.
6 partitions = parallélisme du job (1 tâche Spark par partition) avec de la marge pour monter en charge ;
la DLQ, à faible débit, n'a besoin que d'une partition (ordre global de diagnostic).

**LogAppendTime** : l'horodatage Kafka est attribué par le broker à l'écriture. Il sert à mesurer le retard
(`ingest_lag_ms = kafka_ts − event_time`) indépendamment de l'horloge du producteur, et il est stocké :
un rejeu donne donc le même verdict « en retard ».

## 3. Tables PostgreSQL / TimescaleDB

DDL complet et idempotent : [`sql/init/01_schema.sql`](../sql/init/01_schema.sql).

| Table | Clé primaire | Écriture | Contenu |
|---|---|---|---|
| `aircraft_positions` (hypertable, rétention 7 j) | `(event_id, event_time)` | `INSERT … ON CONFLICT DO NOTHING` | positions valides, `is_late`, `ingest_lag_ms`, coordonnées Kafka |
| `flight_metrics_1m` (hypertable, rétention 30 j) | `(icao24, window_start)` | upsert (écrase) | agrégats par avion et fenêtre d'1 min : n_msgs, min/max altitude, delta, max \|vertical_rate\|, squawks d'urgence |
| `alerts` | `alert_id` = sha256(`icao24\|type\|window_start`)[:32] | upsert (garde `first_detected_at`, `acknowledged`) | `SQUAWK_7500/7600/7700`, `ALTITUDE_EXCURSION` |
| `dlq_messages` | `(source_topic, source_partition, source_offset)` | `ON CONFLICT DO NOTHING` | copie interrogeable de la DLQ |
| `batch_audit` | `(run_id, query_name, batch_id)` | upsert | compteurs par micro-batch (un rejeu = même batch_id, autre run_id) |
| `query_progress` | `(run_id, query_name, batch_id)` | upsert | débit, **watermark**, lignes rejetées par le watermark, taille d'état |

Vues : `v_current_watermark`, `v_flight_metrics_status` (`is_final = window_end <= watermark`), `v_latest_positions`.

### Règles d'alerte

| Type | Condition sur une fenêtre d'1 min | Sévérité |
|---|---|---|
| `SQUAWK_7500` | au moins un message avec squawk 7500 (intervention illicite) | CRITICAL |
| `SQUAWK_7700` | idem 7700 (urgence générale) | CRITICAL |
| `SQUAWK_7600` | idem 7600 (panne radio) | HIGH |
| `ALTITUDE_EXCURSION` | `max_alt − min_alt ≥ 3000 ft` **ou** `max |vertical_rate| ≥ 6000 ft/min` | HIGH |

Seuils réglables : `ALERT_ALT_DELTA_FT`, `ALERT_VRATE_FPM`.
