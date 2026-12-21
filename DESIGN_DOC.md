# Design doc — ATC and real-time decisions

> **Brouillon.** Projet final *Streaming Data Processing*, Université Paris-Cité.
> Sujet : télémétrie embarquée d'avions diffusée vers un poste de contrôle aérien, avec alertes en temps réel.

## 1. Problème et objectifs

Un contrôleur doit voir **en quelques secondes** qu'un avion affiche un code d'urgence (7500 intervention
illicite, 7600 panne radio, 7700 urgence générale) ou perd brutalement de l'altitude. Les données sont imparfaites,
comme en vrai : messages dupliqués, en désordre, en retard, parfois corrompus.

| Objectif | Mesure | Cible (stack locale) |
|---|---|---|
| Latence d'alerte | event time → ligne dans `alerts` | < 15 s (trigger 5 s) |
| Exactitude | aucun doublon stocké ; résultats identiques après rejeu | contrôlé par `validate_pipeline.py` et le notebook |
| Robustesse | aucun message invalide ne bloque le flux | 100 % des invalides en DLQ avec une raison |
| Traçabilité | chaque micro-batch audité, watermark visible | `batch_audit`, `query_progress` |
| Coût | 0 € | logiciels libres en local, Colab gratuit |

Hors périmètre : la séparation radar, la prédiction de conflits, la haute disponibilité multi-nœuds.

## 2. Architecture sur le blueprint du cours

> Les étapes ci-dessous suivent le découpage classique *source → ingestion → traitement → stockage/service →
> consommation*, avec les préoccupations transverses. **À aligner sur les intitulés exacts du blueprint du cours.**

```mermaid
flowchart LR
  subgraph S["1. Sources"]
    SIM["Simulateur Python<br/>(défaut, anomalies)"]
    REP["Rejeu JSONL"]
    OSK["OpenSky REST<br/>anonyme, gratuit"]
  end
  subgraph I["2. Ingestion / transport"]
    RAW[("Kafka<br/>atc.telemetry.raw<br/>6 partitions, clé icao24")]
  end
  subgraph P["3. Traitement : Spark Structured Streaming"]
    Q1["positions_dlq<br/>sans état<br/>parse + validation"]
    Q2["metrics_alerts<br/>watermark 5 min<br/>fenêtres 1 min"]
  end
  subgraph ST["4. Stockage / service"]
    PG[("TimescaleDB<br/>positions, fenêtres,<br/>alertes, DLQ, audit")]
    DLQ[("Kafka<br/>atc.telemetry.dlq")]
    ALT[("Kafka<br/>atc.alerts")]
  end
  subgraph C["5. Consommation"]
    UI["Dashboard Streamlit<br/>bandeau d'alertes, carte"]
    NB["Notebook<br/>validation, métriques"]
  end
  SIM & REP & OSK -->|"producteur idempotent<br/>acks=all"| RAW
  RAW --> Q1 & Q2
  Q1 -->|"ON CONFLICT DO NOTHING"| PG
  Q1 -->|invalides| DLQ
  Q1 -->|invalides| PG
  Q2 -->|"upserts déterministes"| PG
  Q2 --> ALT
  PG --> UI & NB
  X["Transverse : schéma versionné · checkpoints · StreamingQueryListener · rétention · .env"]:::t
  classDef t fill:#f6f6f6,stroke:#999,stroke-dasharray:3 3
```

**Flux.** Le producteur publie un JSON par avion et par seconde, avec `icao24` comme clé. Spark lance deux requêtes
indépendantes sur le même topic, chacune avec son checkpoint :

1. **`positions_dlq`** (sans état) : `from_json` en mode PERMISSIVE, puis une chaîne de règles qui donne la première
   raison d'échec (`MALFORMED_JSON`, `MISSING_OR_INVALID_TYPE:lat`, `INVALID_SQUAWK`, `OUT_OF_RANGE:lat`…).
   Les messages valides vont dans `aircraft_positions`, avec `is_late` et `ingest_lag_ms` ; les invalides vont dans
   le topic DLQ **et** dans `dlq_messages`.
2. **`metrics_alerts`** (avec état) : messages valides et non tardifs → `withWatermark(event_time, 5 min)` → fenêtre
   tumbling d'1 min par `icao24` (min/max altitude, max |taux vertical|, ensemble des squawks d'urgence,
   `approx_count_distinct(event_id)`) en mode **update**. Chaque micro-batch met à jour `flight_metrics_1m`, en déduit
   les alertes, les écrit dans `alerts` et les publie sur `atc.alerts`.

## 3. Choix techniques et alternatives écartées

| Sujet | Choix | Alternatives écartées et pourquoi |
|---|---|---|
| Transport | **Apache Kafka 3.8 en KRaft** (image officielle `apache/kafka`) | *Redpanda* : compatible mais sous licence BSL. *RabbitMQ* : pas de journal rejouable par offset, or le rejeu est au cœur du sujet. *ZooKeeper* : inutile depuis KRaft. |
| Traitement | **Spark Structured Streaming 3.5** (micro-batch) | *Flink* : meilleure latence et état plus fin, mais plus lourd à déployer et PyFlink moins mûr. *Kafka Streams* : JVM uniquement. *Continuous processing* de Spark : expérimental, sans agrégations. Une latence de quelques secondes suffit pour un bandeau d'alerte. |
| Écriture | **`foreachBatch` + psycopg2 `execute_values` avec `ON CONFLICT`** | *Sink JDBC de Spark* : pas d'upsert, donc pas d'idempotence. *Transactions Kafka exactly-once* : non supportées par le sink Kafka de Spark. |
| Stockage | **TimescaleDB** (PostgreSQL + hypertables, rétention) ; repli PostgreSQL pur dans Colab | *MongoDB* : upserts possibles, mais SQL, vues et fenêtres temporelles plus naturels en PostgreSQL. *InfluxDB* : peu adapté aux upserts par clé métier et aux alertes acquittables. *Delta Lake* : orienté lakehouse/batch, surdimensionné ici. |
| Dashboard | **Streamlit** (rafraîchissement par `st.fragment`) | *Grafana* : excellent pour des séries temporelles, mais l'acquittement d'alertes et la carte contextualisée demandent plus de travail. Reste compatible : il suffit de le brancher sur la même base. |
| Format | **JSON + JSON Schema versionné** (`schema_version`) | *Avro + Schema Registry* : plus compact et typé, mais un service de plus. C'est l'évolution naturelle si le schéma bouge souvent. |
| Clé de partition | **`icao24`** | *Aléatoire / round-robin* : casse l'ordre par avion. *callsign* : peut être absent ou changer en vol. |
| Retard | **retard = `kafka_ts (LogAppendTime) − event_time` > 5 min**, exclu avant l'agrégat ; watermark de même valeur | *Se reposer uniquement sur le watermark* : le résultat dépendrait de l'ordre d'arrivée et un rejeu donnerait d'autres fenêtres. *CreateTime* : dépend de l'horloge du producteur. |
| Agrégats | **fonctions insensibles aux doublons** (min, max, collect_set, approx_count_distinct) | `count`/`avg` : un doublon non filtré fausserait le résultat. `dropDuplicates` en streaming : un second opérateur avec état, avec un état plus gros. |
| Source réelle | **OpenSky REST anonyme** (option, repli automatique sur le simulateur) | *ADS-B Exchange et API commerciales* : clé ou paiement. |

## 4. Fiabilité : temps, ordre, doublons, erreurs

- **Event time** : `event_time_ms`, mesuré à bord. Le temps de traitement ne sert qu'à mesurer la latence.
- **Désordre** : un décalage fixe de 0 à 500 ms par avion et des doublons renvoyés 0 à 3 s plus tard. Les fenêtres
  sont calculées en event time, donc le désordre n'a pas d'effet tant qu'il reste sous le watermark.
- **Événement à +10 min** : injecté à t+45 s (puis toutes les 5 min dans Docker). Il est stocké dans
  `aircraft_positions` avec `is_late = true` (auditable, rejouable en batch), il **ne modifie aucune fenêtre** et
  apparaît dans le KPI « Événements tardifs ».
- **Doublons** : environ 2 % de renvois octet pour octet. Ils sont absorbés par la clé `event_id` (déterministe)
  en base et n'ont aucun effet sur les agrégats.
- **Invalides** : 7 variantes (JSON tronqué, champ manquant, type faux, hors bornes, squawk non octal, icao24
  invalide, version de schéma inconnue). Elles partent en DLQ avec la raison et les coordonnées Kafka d'origine,
  et le flux ne s'arrête jamais.
- **Checkpointing** : un répertoire par requête (offsets, état des fenêtres, commits). Après un arrêt, la reprise
  rejoue au plus le dernier micro-batch non validé.
- **Observabilité** : un `StreamingQueryListener` alimente `query_progress` (débit, watermark, lignes rejetées,
  taille d'état) ; `batch_audit` compte valides, invalides et tardifs par batch.

## 5. Confidentialité, PII et sécurité

- **Mode par défaut (simulateur)** : aucune donnée personnelle. Les identifiants appartiennent à un bloc fictif
  (`a1b…`) et les indicatifs sont `SIMxxx`.
- **Mode OpenSky (données réelles)** : l'adresse `icao24` et l'indicatif sont diffusés publiquement en ADS-B, mais
  ils permettent de remonter à un aéronef puis à son propriétaire. Pour l'aviation privée, ce propriétaire est une
  personne physique : **position + identifiant = donnée personnelle indirecte au sens du RGPD**. Mesures prévues :
  - **minimisation** : aucun croisement avec un registre d'immatriculation ou de propriétaires, et aucun champ
    stocké au-delà du besoin ;
  - **pseudonymisation** (`--pseudonymize`) : `icao24` est remplacé par un HMAC-SHA256 tronqué à 6 caractères
    hexadécimaux (même format, donc partitionnement et déduplication inchangés) et l'indicatif est supprimé. La clé
    `ATC_PSEUDO_KEY` est lue dans l'environnement et n'est jamais commitée. Limite : 24 bits de sortie, soit
    16,7 M valeurs. Paradoxe des anniversaires : environ 0,3 % de chances d'au moins une collision pour
    300 avions (une zone régionale), mais quasi-certitude au-delà de 10 000 (≈ 3 paires attendues). L'impact
    est faible : deux avions confondus n'écrasent un message que s'ils émettent à la même milliseconde. À grande
    échelle, il faudrait un pseudonyme plus long, donc une v2 du schéma ;
  - **rétention limitée** : 7 jours pour les positions et les topics bruts, 30 jours pour les agrégats, les
    alertes et la DLQ (politiques Timescale et `retention.ms`) ;
  - **finalité** : démonstration pédagogique, respect des conditions d'usage non commercial d'OpenSky, qui exclut
    déjà les appareils protégés (listes de type LADD).
- **DLQ** : elle conserve le message brut, donc des données identifiantes en mode réel. Elle a la même rétention
  et le même accès que la table principale.
- **Secrets** : `.env` (ignoré par git) pour Docker ; dans le notebook, variable d'environnement, secret Colab ou
  mot de passe aléatoire propre à la session. Aucun secret dans le code ni dans le notebook.
- **Limites assumées** (déploiement local) : Kafka en PLAINTEXT, dashboard sans authentification, ports exposés
  sur localhost. En production, il faudrait TLS/SASL, de l'authentification (SSO) sur le dashboard et des rôles
  PostgreSQL distincts : écriture pour Spark, lecture plus acquittement pour l'interface.

## 6. Exécution et tests

| Niveau | Quoi | Commande |
|---|---|---|
| Unitaire | simulateur déterministe, conformité au JSON Schema, injections (doublons octet pour octet, retard ≥ 10 min, invalides cassant le schéma), rejeu, mapping OpenSky, pseudonymisation | `pytest -q` |
| Spark (batch) | raison DLQ attendue pour chaque variante invalide, marquage `is_late`, alertes sur le scénario, agrégats identiques avec ou sans doublons | `pytest tests/test_spark_transforms.py` (Java 17 + pyspark) |
| Spark (streaming) | même plan que `metrics_alerts` (watermark, update, foreachBatch) sur une source `rate` | idem (Linux/Colab) |
| Bout en bout | base comparée au manifeste des injections ; export `metrics.json` + CSV | `python scripts/validate_pipeline.py` |
| Idempotence | rejeu complet avec nouveau checkpoint, tables comparées avant/après | notebook, cellule 14, ou README « deux fois » |

Démarrage : `docker compose up -d --build` (détails dans le README). Le notebook reproduit tout dans Colab sans Docker.

## 7. Les trois questions

### When is it final?

Chaque sortie a sa propre règle de finalité :

| Sortie | Disponible | Définitive |
|---|---|---|
| Position (`aircraft_positions`) | au micro-batch suivant (≈ 5 s) | **immédiatement** : ligne immuable (`DO NOTHING`) |
| Fenêtre d'1 min (`flight_metrics_1m`) | dès le premier message (mode update, valeur provisoire) | quand le **watermark** dépasse `window_end`, soit `max(event_time) − 5 min` : environ 6 min après le début de la fenêtre. La vue `v_flight_metrics_status.is_final` l'indique. |
| Alerte (`alerts`) | dès le premier message anormal (≈ 5 à 10 s) : c'est ce qui compte en ATC | en même temps que sa fenêtre. Une alerte n'est jamais retirée : les agrégats sont **monotones** (min et max ne peuvent que s'élargir, l'ensemble des squawks ne peut que grossir), donc une valeur provisoire est une borne qui ne sera jamais démentie. Seuls ses détails peuvent s'enrichir. |
| Événement à plus de 5 min de retard | stocké avec `is_late` | n'entre jamais dans une fenêtre en streaming. Pour l'intégrer, il faut un retraitement batch explicite. |

Limite : le watermark n'avance que si des données arrivent. Si toutes les sources s'arrêtent, les dernières
fenêtres restent provisoires jusqu'à la reprise.

### How big is it?

Hypothèses mesurées : un message fait ~320 octets en JSON (~400 octets avec l'enveloppe Kafka avant
compression lz4), à 1 message par avion et par seconde.

| Échelle | Débit | Kafka brut / jour | PostgreSQL positions / jour | État Spark |
|---|---|---|---|---|
| Démo (25 avions) | 25 msg/s, ~10 Ko/s | 2,2 M msg, ~0,7 Go (×7 j ≈ 5 Go avant compression) | ~2,2 M lignes, ~0,7 Go avec index (×7 j ≈ 5 Go) | ~25 avions × 7 fenêtres ouvertes ≈ 175 entrées, quelques centaines de Ko |
| Espace aérien type Europe (ordre de grandeur : ~10 000 vols simultanés en pointe) | ~10 000 msg/s, ~3–4 Mo/s | ~860 M msg, ~280 Go | ~860 M lignes, ~250–300 Go | ~70 000 fenêtres ouvertes, quelques dizaines de Mo |

Conséquences pour passer à l'échelle :

- **Kafka** : 6 partitions tiennent largement la démo. Pour 10 000 msg/s, prévoir 12 à 24 partitions et plusieurs
  brokers. La clé `icao24` répartit bien la charge dès qu'il y a beaucoup d'avions (avec 25 avions, 3 à 5 par
  partition).
- **Spark** : l'état reste petit, car il est borné par le watermark. Pour un gros état, passer au state store RocksDB.
- **Stockage** : c'est le vrai poste de coût. Il faudrait activer la compression Timescale (souvent ×10 sur ce genre
  de séries), réduire la résolution des positions anciennes (*continuous aggregates*) et garder la rétention de 7 jours.
- **Dashboard** : les requêtes sont bornées par l'horizon choisi et indexées (`icao24, event_time`).

### What if it runs twice?

| Scénario | Effet | Pourquoi |
|---|---|---|
| Le producteur renvoie un message (retry réseau) | aucun doublon dans Kafka | `enable.idempotence=true`, `acks=all` |
| Un même événement est publié deux fois (doublon applicatif, rejeu `--replay-keep-time`) | une seule ligne en base | `event_id` = UUIDv5(`icao24`, `event_time`) : même événement, même identifiant. Écriture en `ON CONFLICT DO NOTHING`, agrégats insensibles aux doublons. |
| Spark plante au milieu d'un batch puis redémarre sur le même checkpoint | le batch est rejoué, **tables PostgreSQL identiques** | `foreachBatch` est au-moins-une-fois, mais toutes les écritures sont idempotentes (`DO NOTHING`, upserts dont les clés et les valeurs sont déterministes). Le rejeu apparaît dans `batch_audit` (même `batch_id`, autre `run_id`). |
| Retraitement complet : nouveau checkpoint, relecture depuis l'offset 0 | **tables identiques**, vérifié par le notebook | le verdict « en retard » vient de données stockées dans le message (LogAppendTime − event_time) et non de l'ordre d'arrivée. Les fenêtres sont donc recalculées à l'identique, et `alert_id` est un hash déterministe. |
| Un contrôleur a acquitté une alerte, puis rejeu | l'alerte reste acquittée | l'upsert n'écrase ni `acknowledged` ni `first_detected_at` |
| Topics de sortie Kafka (`atc.telemetry.dlq`, `atc.alerts`) | **doublons possibles** (au-moins-une-fois) | assumé : les consommateurs dédupliquent par `(partition, offset)` d'origine pour la DLQ, par `alert_id` pour les alertes |
| Deux instances du job en parallèle sur le **même** checkpoint | **à proscrire** | risque de corruption du checkpoint. Les tables resteraient cohérentes grâce à l'idempotence, mais l'orchestration (un seul conteneur `spark`, `restart: unless-stopped`) doit garantir une instance unique. |

## 8. Run Results (`run1-bad5a0`)

Exécution complète du notebook dans Google Colab (mode `embedded` : Kafka 3.8.1 KRaft, PostgreSQL sans
TimescaleDB, Spark 3.5.3 en `local[*]`). Les artefacts sont archivés dans
[`docs/runs/run1-bad5a0/`](docs/runs/run1-bad5a0/) : `metrics.json`, `idempotence.json`, CSV, manifeste des
injections et notebook exécuté. Les 9 contrôles de `validate_pipeline.py` sont **PASS** (8 bloquants, 1 informatif).
Les tests unitaires de la cellule 9 donnent **18 passed**, y compris le test de la requête streaming.

**Paramètres du run** (cellule 1 du notebook, différents des défauts Docker) : 15 avions, producteur pendant
240 s, `ALLOWED_LATENESS_S = 120` (watermark et seuil « en retard »), trigger de 5 s.

| Mesure | Valeur | Source |
|---|---|---|
| Messages dans `atc.telemetry.raw` | 3 696 = 3 601 positions uniques + 79 doublons + 16 invalides | `idempotence.json` (`kafka_before`), `injections.jsonl` |
| Positions stockées | **3 601**, dont **3 601** `event_id` distincts, **15** avions | `metrics.json` |
| Doublons injectés | **79**, tous retrouvés une seule fois en base | `metrics.json` (checks) |
| Événement à +10 min | **1** injecté, **1** marqué `is_late` (retard mesuré de 600 148 ms), **0** fenêtre contaminée | `metrics.json`, `injections.jsonl` |
| `rows_dropped_by_watermark` | **0** | `metrics.json`, `query_progress.csv` |
| Fenêtres d'1 min | **75** (15 avions × 5 minutes), dont **30** finales | `metrics.json` |
| `metrics_checksum` (Σ `n_msgs`) | **3 599** | `metrics.json` |
| DLQ | **16/16** invalides, **7** raisons distinctes | `metrics.json`, `dlq_by_reason.csv` |
| Alertes | **8** alertes consolidées, pour **35** émissions cumulées | `alerts.csv`, `batch_audit.csv` |
| Micro-batches audités | **58** = 32 `positions_dlq` + 26 `metrics_alerts` | `batch_audit.csv` |
| Durée médiane d'un batch | `positions_dlq` **7 647,5 ms**, `metrics_alerts` **7 851,5 ms** | `batch_audit.csv` (`duration_ms`) |
| Latence Kafka → base (`ingest_to_db_ms`, positions à l'heure) | p50 **10 559,3 ms**, p95 **16 752,8 ms**, p99 **21 130,7 ms** | `metrics.json` |

**DLQ : correspondance exacte entre variantes injectées et raisons.**

| Variante injectée | Raison DLQ | n |
|---|---|---|
| `altitude_as_text` | `MISSING_OR_INVALID_TYPE:altitude_ft` | 3 |
| `bad_icao24` | `INVALID_ICAO24` | 3 |
| `bad_squawk` | `INVALID_SQUAWK` | 2 |
| `truncated_json` | `MALFORMED_JSON` | 2 |
| `wrong_schema_version` | `UNSUPPORTED_SCHEMA_VERSION` | 2 |
| `lat_out_of_range` | `OUT_OF_RANGE:lat` | 2 |
| `missing_lat` | `MISSING_OR_INVALID_TYPE:lat` | 2 |

**Alertes : 8 consolidées.**

| Type | n | Avions / fenêtres |
|---|---|---|
| `SQUAWK_7700` | 4 | SIM100 (anomalie programmée à t+20 s) sur 2 fenêtres, SIM111 (anomalie aléatoire à t+183 s) sur 2 fenêtres |
| `SQUAWK_7600` | 2 | SIM102, 2 fenêtres |
| `SQUAWK_7500` | 1 | SIM103, 1 fenêtre |
| `ALTITUDE_EXCURSION` | 1 | SIM101. Déclenchée par le taux vertical (8 000 ft/min ≥ 6 000) et non par le delta d'altitude (1 800 ft < 3 000), car l'avion partait de 3 800 ft et le simulateur plafonne la descente à 2 000 ft. |

Les **35 émissions** correspondent à la somme de `n_alerts` sur les 26 batches de `metrics_alerts`. En mode
*update*, chaque batch qui met à jour une fenêtre réémet ses alertes. L'upsert sur `alert_id` les consolide en
**8 lignes**. Le topic `atc.alerts` contenait d'ailleurs exactement 35 messages avant le rejeu.

**Lecture des chiffres.**

- **`metrics_checksum = 3 599` pour 3 600 positions à l'heure** (3 601 − 1 tardive). Chaque position appartient à
  exactement une fenêtre : un comptage exact donnerait 3 600. L'écart de 1 (0,03 %) vient très probablement
  d'`approx_count_distinct` (HyperLogLog++), choisi parce qu'il ignore les doublons. Aucune perte n'est en cause :
  `rows_dropped_by_watermark = 0` et aucune fenêtre n'est contaminée. Le checksum reste un bon témoin de
  stabilité (identique après rejeu), mais pas un compteur exact.
- **`rows_dropped_by_watermark = 0`** : c'est attendu. L'événement à +10 min est écarté par le filtre `is_late`
  *avant* le watermark (choix de conception, section 3) ; le watermark ne le voit donc jamais. Ce compteur montre
  surtout qu'aucun événement à l'heure n'a été perdu.
- **30/75 fenêtres finales** : le dernier watermark enregistré vaut 17:10:32.065 UTC. Les fenêtres terminées à
  17:09 et 17:10 (2 × 15 = 30) sont finales ; les 45 suivantes restent provisoires, car le producteur s'est arrêté
  et le watermark n'avance plus sans données. C'est la limite décrite dans *When is it final?*.
- **Σ `n_written` de `positions_dlq` = 3 620 pour 3 601 lignes** (`batch_audit.csv`) : 19 doublons sont arrivés dans un autre
  micro-batch que leur original, donc la déduplication intra-batch ne pouvait pas les voir. C'est la clé primaire
  `(event_id, event_time)` qui les a absorbés : l'idempotence du sink est indispensable, pas décorative.
- **Latence** : la médiane de `trigger_ms` (8 321 ms pour `positions_dlq`, 9 045,5 ms pour `metrics_alerts`,
  `query_progress.csv`) dépasse l'intervalle de 5 s. Les micro-batches s'enchaînent donc sans pause sur la VM
  Colab, et la latence observée (p95 16,8 s) dépasse l'objectif de 15 s de la section 1 pour cet environnement.
- **État Spark** : 60 lignes d'état au maximum pour `metrics_alerts` (`query_progress.csv`), conforme à
  l'estimation « petit et borné par le watermark ».

### Idempotence Validation

Rejeu complet après le run 1 (cellule 14) : **nouveau checkpoint**, relecture de `atc.telemetry.raw` depuis
l'offset 0, `TRIGGER_MODE = available_now`. Résultat (`idempotence.json`) : **`idempotent: true`**.

| Clé | Avant | Après | Δ |
|---|---|---|---|
| `positions` | 3 601 | 3 601 | 0 |
| `positions_distinct_event_id` | 3 601 | 3 601 | 0 |
| `positions_late` | 1 | 1 | 0 |
| `metric_windows` | 75 | 75 | 0 |
| `metrics_checksum` | 3 599 | 3 599 | 0 |
| `alerts` | 8 | 8 | 0 |
| `dlq` | 16 | 16 | 0 |
| `batches` (audit, hors `stable_keys`) | 58 | 61 | +3 |

| Topic Kafka | Avant | Après | Lecture |
|---|---|---|---|
| `atc.telemetry.raw` | 3 696 | 3 696 | entrée relue, jamais réécrite |
| `atc.telemetry.dlq` | 16 | 32 | les 16 invalides sont republiés : sortie au-moins-une-fois |
| `atc.alerts` | 35 | 43 | +8, soit une émission par alerte consolidée : cohérent avec un rejeu `availableNow` qui agrège tout l'historique en un seul passage, au lieu de 26 mises à jour successives |

Toutes les tables PostgreSQL (les 7 `stable_keys`) sont identiques : sorties idempotentes. Les topics de sortie
Kafka reçoivent des copies : c'est le compromis *au-moins-une-fois* assumé dans *What if it runs twice?*. Les
consommateurs dédupliquent par `(partition, offset)` d'origine pour la DLQ, par `alert_id` pour les alertes.

## 9. Risques et suites

- Faux positifs d'altitude sur des données réelles bruitées : lisser sur 2 fenêtres ou exiger 2 messages consécutifs.
- Persistance d'une urgence : aujourd'hui une alerte par fenêtre d'1 min. On pourrait regrouper en « incident »
  (session window ou `flatMapGroupsWithState`).
- Évolution du schéma : passer à Avro et à un Schema Registry, en gardant la v1 lisible pendant la transition.
- Tests de charge : faire monter `--aircraft` (1 000, puis 5 000) et relever `query_progress.processed_rows_per_sec`
  et la latence p95 exportée.
