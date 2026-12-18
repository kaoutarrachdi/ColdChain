# Chaîne du froid connectée : ingestion, Bronze et Silver (Étudiant 1)

Périmètre : simulateur → MQTT → Kafka → **Bronze** (Parquet / MinIO) → **Silver** (table Hudi `silver_mesures`).

```
simulator.py ─MQTT─► Mosquitto ─► mqtt_to_kafka.py ─► Kafka (temperature_transport)
                                                         │  Spark Streaming (bronze_ingest.py)
                                                         ▼
                                       MinIO  s3a://bronze/temperature/   (Parquet, partition date=)
                                                         │  Spark batch incrémental (silver_ingest.py)
                                                         ▼
                                       MinIO  s3a://silver/silver_mesures/ (Hudi Copy-on-Write)
```

## 1. Requirements
- Docker Desktop lancé, Python 3.10+.
- Dans le dossier du projet : `python -m venv .venv`, activer (`.venv\Scripts\activate` sous Windows), puis `pip install -r requirements.txt`.
- **Activer le venv dans chaque nouveau terminal** qui lance un script Python.

## 2. Services et ports (sur la machine hôte)
| Service | Port hôte | Dans le réseau Docker |
|---|---|---|
| Mosquitto (MQTT) | **11883** (Windows) | `mosquitto:1883` |
| Kafka | 9092 | `kafka:29092` |
| MinIO S3 | **9010** | `minio:9000` |
| Console MinIO | **9011** | |

Identifiants MinIO par défaut : `minioadmin` / `minioadmin123` (modifiables via un fichier `.env` : `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`).
Buckets créés automatiquement : `bronze`, `silver`, `gold`, `checkpoints`. Topic Kafka : `temperature_transport` (3 partitions, clé = `id_vehicule`).

> MinIO ne publie plus ses images officielles sur Docker Hub : le projet utilise les miroirs `scnd/minio-mirror` et `scnd/mc-mirror` (copies non modifiées).

## 3. Démarrage (dans cet ordre)
```bash
# 1. Infrastructure
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.ingestion.yml ps -a      # kafka, minio, mosquitto : Up ; kafka-init, minio-init : Exited (0)

# 2. Pont MQTT -> Kafka (terminal 1, venv activé)
python bridge\mqtt_to_kafka.py

# 3. Simulateur (terminal 2, venv activé) : NE PAS l'arrêter pendant la démo
python simulator\simulator.py --vehicules 4 [--geolife-dir chemin\vers\Geolife\Data]

# 4. Bronze en streaming (terminal 3)
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-bronze
```
Le premier lancement d'un job Spark télécharge des jars (plusieurs minutes). Ils sont ensuite réutilisés pour Silver (volume `ivy_silver`).

## 4. Jobs Spark (version Spark 3.5.1, un conteneur par job)
| Service | Rôle |
|---|---|
| `spark-bronze` | Streaming Kafka → Parquet partitionné par `date`, checkpoint `s3a://checkpoints/bronze_temperature/` |
| `spark-silver` | **Incrémental** : traite les lignes Bronze arrivées depuis le dernier commit (filtre `ingest_ts`), nettoie, enrichit, upsert Hudi |
| `spark-demo` | Démonstration : commits Hudi, time travel, lecture incrémentale |
| `spark-validate` | (facultatif) compare les incidents injectés (`verite_terrain.jsonl`) à Silver |

```bash
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-silver   # lancer Silver
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-demo     # démo time travel
# Rechargement complet de Silver (ignore le mode incrémental) :
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm -e FULL_RELOAD=1 spark-silver
```
Silver s'arrête seul à la fin (code 0) et affiche un bilan : lignes lues, doublons et valeurs aberrantes supprimés, total de la table. S'il n'y a rien de nouveau en Bronze, il n'écrit rien et ne crée pas de commit.

## 5. Contrat JSON (message MQTT / Kafka)
Voir `contrat_json.md`. Champs : `msg_id`, `id_vehicule`, `ts`, `temperature`, `porte_ouverte`, `groupe_froid_actif`, `lat`, `lon`, `type_produit` (`frais` / `surgele`), `anciennete_jours`.

## 6. Schéma de la table `silver_mesures` (Hudi, Copy-on-Write)
Chemin : `s3a://silver/silver_mesures/` — clé : `id_vehicule` + `ts` — champ de préfusion : `ts` — partition : `date` (format `yyyy-MM-dd`, style Hive).

| Colonne | Type | Description |
|---|---|---|
| `id_vehicule` | string | Identifiant du véhicule (V001, V002…) |
| `ts` | timestamp | Horodatage de la mesure (temps simulé, UTC) |
| `msg_id` | string | Identifiant du message d'origine |
| `temperature` | double | Température mesurée (°C), valeurs aberrantes déjà retirées |
| `porte_ouverte` | boolean | Porte ouverte au moment de la mesure |
| `groupe_froid_actif` | boolean | `false` pendant une panne du groupe frigorifique |
| `lat`, `lon` | double | Position GPS |
| `type_produit` | string | `frais` ou `surgele` |
| `anciennete_jours` | int | Âge du groupe froid (feature pour MLlib) |
| `t_min`, `t_max` | double | Plage cible : frais 0 à 4 °C, surgelé −25 à −18 °C |
| `hors_plage` | boolean | `true` si `temperature` est hors de `[t_min, t_max]` |
| `ingest_ts` | timestamp | Heure d'arrivée en Bronze (sert au mode incrémental) |
| `date` | string | Partition : jour de `ts` |

Hudi ajoute les colonnes `_hoodie_commit_time`, `_hoodie_commit_seqno`, `_hoodie_record_key`, `_hoodie_partition_path`, `_hoodie_file_name`.

## 7. Notes pour les autres étudiants
**Étudiant 2 (Spark / MLlib)** — versions utilisées : Spark 3.5.1, `hudi-spark3.5-bundle_2.12:0.15.0`, `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262`. Configuration commune à reprendre : sérialiseur Kryo, extension `HoodieSparkSessionExtension`, catalogue `HoodieCatalog`, registrar Kryo `HoodieSparkKryoRegistrar`, et pour S3A : `fs.s3a.endpoint=http://minio:9000`, `path.style.access=true`, `ssl.enabled=false`. Lecture : `spark.read.format("hudi").load("s3a://silver/silver_mesures/")`. Mes jobs tournent en mode `local[2]` ; à décider ensemble s'ils passent sur ton cluster.

**Étudiant 3 (Airflow / Docker final)** — le DAG « déclenchement incrémental Silver » peut lancer `docker compose ... run --rm spark-silver` (ou `up spark-silver`) : le job est incrémental et idempotent, et se termine avec le code 0. Services à reprendre dans le compose final : ceux de `docker-compose.ingestion.yml` et `docker-compose.spark.yml`.

## 8. Points d'attention
- **Temps simulé** : avec les réglages par défaut, il s'écoule 30 fois plus vite que le temps réel (1 mesure/s par véhicule). Les `ts` et les dossiers `date=` sont donc en avance sur l'horloge du PC.
- **Ne pas redémarrer le simulateur** pendant une démo : il repart de l'heure actuelle et peut rejouer des horodatages déjà produits (mêmes clés `id_vehicule` + `ts`, qui sont alors écrasées). Pour un redémarrage propre, utiliser `--start` avec une date postérieure au dernier `ts`.
- `verite_terrain.jsonl` (incidents injectés) est écrasé à chaque lancement du simulateur : le copier avant de relancer.
- Si Kafka s'arrête au démarrage avec `UnknownHostException` : redémarrer Docker Desktop et relancer.
- Si un port est déjà utilisé : modifier la ligne `ports:` du service concerné.

## 8bis. Produire le jeu de données de l'Étudiant 2 (historique reproductible)
Même `--seed` = mêmes données : chacun peut régénérer exactement le même historique, sans échanger de gros fichier.
```bash
# 1. Générer 7 jours simulés, 8 véhicules, incidents répétés chaque jour (venv activé)
python simulator\simulator.py --vehicules 8 --no-sleep --duration-h 168 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl
# 2. Rejouer dans Kafka (infrastructure démarrée ; le pont n'est pas nécessaire)
python bridge\jsonl_to_kafka.py historique.jsonl
# 3. Bronze en une passe : traite tout ce qui est dans Kafka puis s'arrête
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm -e BRONZE_ONCE=1 spark-bronze
# 4. Silver, puis contrôle qualité
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-silver
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-controle
# 5. (facultatif) les incidents injectés sont-ils retrouvés ?   Windows : set TRUTH_FILE=./verite_historique.jsonl
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-validate
```
Sans `--cycle-h`, chaque véhicule ne subit son scénario d'incident qu'**une seule fois**, au début de la simulation. Ne pas lancer `spark-bronze` en continu en même temps que l'étape 3 (même checkpoint).

## 8ter. Particularités des données (à connaître pour le streaming et MLlib)
- **Le flux Kafka contient du bruit volontaire** : ~2 % de doublons (même `msg_id`), ~0,5 % de valeurs aberrantes (−99, 85, 999) et ~2 % de messages en retard (jusqu'à ~5 min de temps simulé). Le streaming doit dédupliquer (`msg_id`) et utiliser un watermark. Silver est déjà propre.
- **Scénario fixé par véhicule** : V001/V005 normaux, V002/V006 portes longues, V003/V007 pannes du groupe, V004/V008 dérive puis panne. **Ne pas utiliser `id_vehicule` comme variable du modèle** (il révélerait le scénario). La dérive est visible dans la température avant la panne et l'ancienneté du groupe est plus élevée sur ces véhicules.
- **Les incidents sont déséquilibrés** (quelques % du temps) : prévoir la gestion du déséquilibre de classes.
- **Découpage anti-fuite** : utiliser un découpage temporel (par exemple jours 1 à 5 pour l'entraînement, 6 à 7 pour le test) : l'historique couvre 7 jours.
- Une panne du groupe n'est pas toujours visible dans la température seule : la nuit, la température monte plus lentement. `groupe_froid_actif` et `porte_ouverte` donnent le signal direct.
- Le temps simulé s'écoule 30 fois plus vite que le temps réel en mode direct : raisonner en temps d'événement (`ts`), pas en heure d'horloge.

## 9. Remise à zéro complète (sans retélécharger les jars)
1. Arrêter simulateur, pont et `spark-bronze`.
2. Vider MinIO :
```bash
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123 ; mc rm --recursive --force local/bronze/temperature ; mc rm --recursive --force local/silver/silver_mesures ; mc rm --recursive --force local/checkpoints/bronze_temperature"
```
3. Recréer le topic Kafka (obligatoire, sinon Bronze relit les anciens messages) :
```bash
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic temperature_transport
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic temperature_transport --partitions 3 --replication-factor 1
```
4. Redémarrer pont, simulateur, puis `spark-bronze`.

## 10. État de validation
Testé sur la machine de l'Étudiant 1 : infrastructure, simulateur → Kafka, Bronze (dont reprise après arrêt), Silver (idempotence, mode incrémental), démonstration time travel / lecture incrémentale.
Non encore testés avec les vraies données : rejeu GeoLife et `validate_pannes.py`.

## 11. État de validation (mise à jour)
- Tests pytest locaux : 7 passent, 1 test PySpark est skip hors conteneur Spark.
- Configuration Docker Compose fusionnée validée par `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet`.
- Docker Desktop n'était pas disponible sur cette machine : le démarrage `up -d --wait` et le pipeline complet sont marqués non exécutés.
- Jeu 28 jours réel généré avec seed 42 : 1 316 119 messages, 16 véhicules, du 2026-11-01 au 2026-11-28.
- Modèle officiel : `risk_model_v2`. Ancien `risk_random_forest_v1` conservé intact.

## 12. Nouvelles commandes reproductibles
```bash
make up
make data
make bronze
make silver
make gold
make ml
make test
make reset
```

Commande historique directe :
```bash
python simulator/simulator.py --seed 42 --vehicules 16 --no-sleep --duration-h 672 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl
```
Temps indicatif : quelques minutes selon le CPU. Résultat attendu : 28 jours continus, 16 véhicules, graines reproductible 42.

## 13. Sécurité — labo uniquement
Mosquitto est configuré en accès anonyme et Kafka utilise PLAINTEXT. Ne pas exposer ces services sur un réseau non isolé. Les ports hôte sont liés à `127.0.0.1` par défaut. Copier `.env.example` vers `.env` et fournir des identifiants réels hors du mode `DEMO=1`. Les secrets ne doivent jamais être commités.

Consulter `HANDOFF_ETUDIANT_3.md` pour l'intégration Étudiant 3 et `CHANGELOG_CORRECTIONS.md` pour le détail des corrections.

## 14. Orchestration Airflow et dashboard Grafana

Le Compose racine `docker-compose.yml` inclut les Compose ingestion et Spark existants, puis ajoute Airflow (LocalExecutor), PostgreSQL de métadonnées, PostgreSQL de présentation et Grafana. Avant le démarrage, copier `.env.example` vers `.env`, remplacer chaque valeur `change-me`, et générer une clé Fernet avec la commande indiquée dans le fichier. Le mot de passe MinIO de démonstration et les protocoles anonymes ne sont acceptables que sur un réseau de laboratoire local.

```bash
# Construire les images d'orchestration et l'image Spark contenant les jobs.
docker compose build bridge-mqtt-kafka spark-runtime airflow-init airflow-webserver airflow-scheduler grafana
# Démarrer l'infrastructure intégrée (les jobs Spark batch sont lancés à la demande).
docker compose up -d --wait
```

- Airflow : http://127.0.0.1:8080 — compte défini par `AIRFLOW_ADMIN_USERNAME` et `AIRFLOW_ADMIN_PASSWORD`.
- Grafana : http://127.0.0.1:3000 — compte défini par `GRAFANA_ADMIN_USER` et `GRAFANA_ADMIN_PASSWORD`.
- Le bridge `bridge-mqtt-kafka` est démarré par le Compose global; ne lancez pas une seconde copie sur l'hôte en parallèle.
- PostgreSQL de présentation : port hôte 5433; ses snapshots sont publiés depuis Hudi par `jobs/publish_dashboard.py`. Hudi demeure la source de vérité.
- Les DAGs quotidiens et de backfill ont besoin des tables Silver/Gold et du modèle actif; le premier parcours de données doit être exécuté avant le scoring.
- Airflow utilise le socket Docker pour lancer les conteneurs Spark. Cela donne à l'ordonnanceur des privilèges équivalents à Docker sur l'hôte : ne pas exposer Airflow ni cette configuration à un réseau non fiable.
- Les connexions `coldchain_minio`, `coldchain_presentation` sont provisionnées par variables d'environnement Docker Compose. L'envoi de courriel reste ignoré (task skipped) tant que `AIRFLOW_CONN_COLDCHAIN_SMTP` et la variable Airflow `COLDCHAIN_REPORT_EMAIL` ne sont pas configuréese.

Voir [docs/deployment.md](docs/deployment.md), [docs/airflow.md](docs/airflow.md), [docs/grafana.md](docs/grafana.md) et le dossier [reports/final_project_audit](reports/final_project_audit) pour les limites et preuves disponibles.
