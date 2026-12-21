# ATC and real-time decisions — télémétrie d'avions en streaming

Projet final *Streaming Data Processing* (Université Paris-Cité).
Des avions (simulés par défaut) émettent leur télémétrie — position, altitude, vitesse, taux vertical, code
transpondeur (squawk) — vers **Kafka**. Un job **Spark Structured Streaming** la valide, route les messages
invalides vers une **DLQ**, calcule des fenêtres en *event time* avec **watermark**, détecte les **alertes**
(squawks d'urgence 7500/7600/7700, variations brusques d'altitude) et écrit de façon **idempotente** dans
**TimescaleDB/PostgreSQL**. Un **dashboard Streamlit** affiche la situation et met les alertes en avant.

Zéro coût : uniquement des logiciels libres en local (ou Google Colab gratuit), aucune API ni clé payante.

```
producteur Python ──► Kafka atc.telemetry.raw ──► Spark Structured Streaming ──► TimescaleDB ──► Streamlit
 (sim / rejeu /        (6 partitions, clé icao24)   ├─ positions_dlq  (sans état)     │
  OpenSky anonyme)                                   │    ├─► aircraft_positions       │
                                                     │    └─► atc.telemetry.dlq + dlq_messages
                                                     └─ metrics_alerts (watermark, fenêtres 1 min)
                                                          ├─► flight_metrics_1m
                                                          └─► alerts + atc.alerts
```

Documentation : [schémas des messages, topics et tables](docs/SCHEMAS.md) · [design doc](DESIGN_DOC.md) ·
[rapport (EN)](docs/report.md) · [artefacts du run de référence `run1-bad5a0`](docs/runs/run1-bad5a0/).

---

## Démarrage rapide (Docker)

Prérequis : Docker Desktop (Windows : backend WSL2) ou Docker Engine + Compose v2, ~4 Go de RAM libres.

**PowerShell (Windows)**

```powershell
git clone <url-du-depot> atc-telemetry-streaming
cd atc-telemetry-streaming
Copy-Item .env.example .env          # puis éditer POSTGRES_PASSWORD dans .env
docker compose up -d --build
docker compose ps
```

**bash (Linux / macOS / WSL)**

```bash
git clone <url-du-depot> atc-telemetry-streaming
cd atc-telemetry-streaming
cp .env.example .env                 # puis éditer POSTGRES_PASSWORD dans .env
docker compose up -d --build
docker compose ps
```

Ordre de démarrage géré par Compose : `kafka` (sain) → `kafka-init` crée les topics → `timescaledb` (sain, schéma
appliqué depuis `sql/init/`) → `producer`, `spark`, `dashboard`.
Au premier lancement, Spark télécharge le connecteur Kafka (~1 min) : suivre avec `docker compose logs -f spark`.

| Interface | URL |
|---|---|
| Dashboard ATC (Streamlit) | http://localhost:8501 |
| Spark UI | http://localhost:4040 |
| Kafka UI (optionnel) | `docker compose --profile tools up -d kafka-ui` puis http://localhost:8080 |

Les premières alertes du scénario de démonstration arrivent dans les 2 minutes : 7700 à t+20 s, descente rapide
à t+35 s, 7600 à t+60 s, 7500 à t+90 s ; l'événement avec 10 min de retard est injecté à t+45 s, puis toutes les 5 min.

### Commandes utiles

```bash
# Journaux
docker compose logs -f producer spark

# Lire les topics
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic atc.alerts --from-beginning --max-messages 5
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic atc.telemetry.dlq --from-beginning --max-messages 5

# Interroger la base
docker compose exec timescaledb psql -U atc -d atc -c "SELECT alert_type, count(*) FROM alerts GROUP BY 1;"
docker compose exec timescaledb psql -U atc -d atc -c "SELECT * FROM v_current_watermark;"

# Arrêter (les données restent) / tout remettre à zéro (topics, base, checkpoints)
docker compose down
docker compose down -v
```

### Autres sources de données

```bash
# Rejeu d'un enregistrement (horodatages recalés sur « maintenant »)
docker compose run --rm producer --source replay --replay-file /app/data/sample_replay.jsonl --late-after -1

# Données réelles OpenSky (API publique anonyme, sans clé ; quotas réduits) avec repli sur le simulateur
# et pseudonymisation (clé fournie par l'environnement, jamais dans le code) :
docker compose stop producer
docker compose run --rm -e ATC_PSEUDO_KEY=<clé-locale> producer --source opensky --fallback-sim --pseudonymize
```

`--record fichier.jsonl` enregistre ce qui est émis, pour un rejeu ultérieur.
Toutes les options : `docker compose run --rm producer --help`.

## Validation et tests

```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements-dev.txt      # bash : .venv/bin/pip install -r requirements-dev.txt
.\.venv\Scripts\python -m pytest -q                       # simulateur, injections, schéma (+ Spark si Java 17 et pyspark)
.\.venv\Scripts\python scripts\validate_pipeline.py      # contrôles de bout en bout sur la base + export dans outputs/
```

`validate_pipeline.py` lit `.env`, compare la base au manifeste des injections (`outputs/injections.jsonl`, écrit
par le producteur) et vérifie : positions ingérées, aucun doublon stocké, doublons injectés présents une seule fois,
événement à +10 min marqué `is_late` et exclu des fenêtres, invalides en DLQ, alertes attendues présentes.
Il exporte `metrics.json` (compteurs, latence p50/p95/p99 Kafka→base) et des CSV.

Tests Spark (`tests/test_spark_transforms.py`) : `pip install pyspark==3.5.3` et Java 17 ; ignorés sinon.
Le test de la requête streaming est ignoré sous Windows sans `HADOOP_HOME` (winutils) ; il tourne sous Linux/Colab.

### Démontrer « et si ça tourne deux fois ? »

```bash
docker compose stop producer                     # figer les entrées
python scripts/validate_pipeline.py --snapshot-only > avant.json
docker compose stop spark
# Retraitement complet : nouveau checkpoint, relecture depuis l'offset 0, arrêt automatique en fin de topic
docker compose run --rm -e CHECKPOINT_DIR=/checkpoints/replay -e TRIGGER_MODE=available_now spark
python scripts/validate_pipeline.py --snapshot-only > apres.json
```

`positions`, `metric_windows`, `metrics_checksum`, `alerts` et `dlq` doivent être identiques dans les deux fichiers ;
seuls `batches` (audit) et les topics de sortie Kafka (au-moins-une-fois) augmentent.

## Notebook (Colab ou local)

[`notebooks/atc_pipeline_colab.ipynb`](notebooks/atc_pipeline_colab.ipynb) :

- **Colab** (mode `embedded`) : *Fichier → Importer le notebook*, puis rendre le code accessible : définir
  `ATC_REPO_URL` (dépôt git public) dans la cellule 1 ou déposer `atc-telemetry-streaming.zip` dans `/content`.
  Le notebook installe Java 17, Kafka 3.8 (KRaft) et PostgreSQL dans la VM, lance Spark et le producteur, valide,
  rejoue tout le topic pour vérifier l'idempotence et exporte `atc_outputs.zip`. Mot de passe : secret Colab
  `ATC_PG_PASSWORD`, sinon généré aléatoirement pour la session.
- **Local** (mode `attach`, avec `docker compose up`) : ne démarre rien, valide la base et exporte les métriques.

Toutes les cellules sont idempotentes (relançables).

## Arborescence

```
atc-telemetry-streaming/
├── README.md                      # ce fichier
├── DESIGN_DOC.md                  # architecture, choix, confidentialité, 3 questions
├── docker-compose.yml             # Kafka (KRaft), kafka-init, TimescaleDB, producer, spark, dashboard, kafka-ui
├── .env.example                   # variables (copier en .env, jamais commité)
├── requirements-dev.txt           # tests et scripts locaux
├── docs/SCHEMAS.md                # messages, topics/partitions, tables, règles d'alerte
├── schemas/telemetry_v1.schema.json
├── sql/init/01_schema.sql         # DDL idempotent (Timescale si présent, sinon PostgreSQL)
├── producer/
│   ├── Dockerfile, requirements.txt
│   └── atc_producer/
│       ├── __main__.py            # CLI, envoi Kafka (producteur idempotent, acks=all)
│       ├── simulator.py           # flotte simulée + scénario d'anomalies
│       ├── injector.py            # doublons, événement à +10 min, messages invalides, manifeste
│       ├── sources.py             # rejeu JSONL, OpenSky anonyme
│       └── privacy.py             # pseudonymisation HMAC
├── spark/
│   ├── Dockerfile, requirements.txt
│   ├── stream_job.py              # 2 requêtes streaming, foreachBatch, checkpoints
│   └── atc_stream/
│       ├── config.py              # configuration par variables d'environnement
│       ├── transforms.py          # parsing, validation, fenêtres, alertes (testables en batch)
│       ├── sinks.py               # écritures idempotentes PostgreSQL, DLQ Kafka
│       └── listener.py            # progression (watermark, débit) -> query_progress
├── dashboard/
│   ├── Dockerfile, requirements.txt
│   └── app.py                     # Streamlit : bandeau d'alertes, carte, KPIs, DLQ, pipeline
├── notebooks/atc_pipeline_colab.ipynb
├── scripts/validate_pipeline.py   # contrôles de bout en bout + export des métriques
├── data/sample_replay.jsonl       # 150 s de vol de 10 avions fictifs (rejeu)
└── tests/                         # pytest : producteur, schéma, transformations Spark
```

## Configuration

Toutes les valeurs ont un défaut ; voir `.env.example` et `spark/atc_stream/config.py`. Les principales :

| Variable | Défaut | Effet |
|---|---|---|
| `ALLOWED_LATENESS_S` | 300 | watermark **et** seuil « en retard » |
| `TRIGGER_INTERVAL` | `5 seconds` | cadence des micro-batches |
| `TRIGGER_MODE` | `processing` | `available_now` : traite l'existant puis s'arrête |
| `STARTING_OFFSETS` | `earliest` | point de départ sans checkpoint |
| `ALERT_ALT_DELTA_FT` / `ALERT_VRATE_FPM` | 3000 / 6000 | seuils d'alerte d'altitude |
| `SIM_AIRCRAFT` | 25 | taille de la flotte simulée |
| `INJECT_*` | voir `.env.example` | taux de doublons / invalides, retard injecté |

## Dépannage

- **Port 5432 ou 9092 déjà pris** : arrêter le service local concerné ou changer le port publié dans `docker-compose.yml`.
- **Le dashboard reste « en attente »** : `docker compose logs spark` (téléchargement du connecteur au premier
  démarrage, ou mot de passe différent entre `.env` et un ancien volume : `docker compose down -v`).
- **Checkpoint incohérent après un `down -v` partiel** : `docker compose down -v` remet topics, base et checkpoints à zéro ensemble.
