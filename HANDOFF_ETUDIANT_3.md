# Handoff — Étudiant 3

## 1. Démarrage en 5 commandes
1. `docker compose -f docker-compose.ingestion.yml up -d --wait`
2. `python simulator/simulator.py --seed 42 --vehicules 16 --no-sleep --duration-h 672 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl && python bridge/jsonl_to_kafka.py historique.jsonl`
3. `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm -e BRONZE_ONCE=1 spark-bronze`
4. `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm -e FULL_RELOAD=1 spark-silver`
5. `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-incidents && docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-kpi && docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml && docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-predict`

Ordre exact : infrastructure → génération/rejeu des données → Bronze → Silver → Gold incidents → Gold KPI → entraînement/prédiction ML.

## 2. Services Docker
- `mosquitto` : 127.0.0.1:1883, MQTT. Healthcheck `mosquitto_sub`, restart unless-stopped.
- `kafka` : 127.0.0.1:9092 (interne kafka:29092), topic `temperature_transport`, PLAINTEXT. Healthcheck `kafka-topics --list`, restart unless-stopped.
- `kafka-init` : crée le topic puis termine avec code 0.
- `minio` : API 127.0.0.1:9010, console 127.0.0.1:9011 (interne minio:9000). Healthcheck `/minio/health/live`, restart unless-stopped.
- `minio-init` : crée bronze/silver/gold/checkpoints puis termine avec code 0.
- Services Spark : `spark-silver`, `spark-student2-incidents`, `spark-student2-gold-incidents`, `spark-student2-gold-kpi`, `spark-student2-ml`, `spark-student2-predict`.

Variables minimales : `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `S3_ENDPOINT`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`, `MODEL_PATH`, `MODEL_VERSION`, `SAMPLING_SECONDS`, `DEMO=1` uniquement pour le laboratoire. Kafka is PLAINTEXT and Mosquitto permits anonymous access; labo uniquement, non sécurisé.

## 3. Tables Gold
### gold_incidents_trajet
- Chemin : `s3a://gold/gold_incidents_trajet/`
- Clé Hudi : `incident_id`
- Partition : `date`
- Colonnes principales : incident_id string, id_vehicule string, type_incident string, date_debut timestamp, date_fin timestamp, duree_incident long, temperature_min/temperature_max double, latitude/longitude double, statut string, updated_ts timestamp, date string.
- Nombre de lignes après la dernière exécution : **non exécuté** — Docker Desktop indisponible.
- Mise à jour : après chaque micro-batch de streaming, puis job de stabilisation batch toutes les heures/jour selon charge.

### gold_kpi_quotidien
- Chemin : `s3a://gold/gold_kpi_quotidien/`
- Clé Hudi : `date,id_vehicule`
- Partition : `date`
- Colonnes : date string, id_vehicule string, nombre_mesures long, température moyenne/min/max double, nombre_mesures_hors_plage long, nombre_ouvertures_portes long, duree_depassements_secondes double, taux_conformite double, duree_arret_grp_secondes double, nombre_incidents long, duree_totale_incidents_secondes double, updated_ts timestamp.
- Nombre de lignes : **non exécuté** — Docker Desktop indisponible.
- Mise à jour : quotidienne, après incidents/KPI et à chaque batch Silver utile.

### gold_risque_panne
- Chemin : `s3a://gold/gold_risque_panne/`
- Clé Hudi : `id_vehicule,date_prediction`
- Partition : `date_prediction`
- Colonnes exactes : `id_vehicule, date_prediction, score_risque, classe_predite, niveau_risque, version_modele`. Types : string, date, double, int, string, string.
- Nombre de lignes : **non exécuté**.
- Mise à jour : après ré-entraînement quotidien ou hebdomadaire, puis prédiction pour D+1.

## 4. Lecture des données
Spark SQL :
```sql
CREATE OR REPLACE TEMP VIEW incidents USING hudi OPTIONS (path 's3a://gold/gold_incidents_trajet');
SELECT * FROM incidents LIMIT 100;
```
Python Spark :
```python
spark.read.format("hudi").load("s3a://gold/gold_kpi_quotidien/").createOrReplaceTempView("kpi")
spark.sql("select * from kpi where date >= '2026-11-01' order by date,id_vehicule").show()
```
Lecture recommandée via Spark SQL sur les tables Hudi. Pour une consommation hors Spark, produire explicitement un export Parquet depuis un job Spark :
```python
spark.read.format("hudi").load("s3a://gold/gold_kpi_quotidien/").write.mode("overwrite").parquet("s3a://gold/exports/gold_kpi_quotidien/")
```
Puis lire l'export depuis Spark, pyarrow ou DuckDB après téléchargement/montage des fichiers dans un stockage accessible. Les requêtes SQL prêtes sont dans `jobs/student_2/sql/`.

## 5. Orchestration Airflow
| Job | Commande docker compose | Durée indicative | Sortie | Idempotent | Dépendances |
|---|---|---:|---|---|---|
| Silver | `run --rm -e FULL_RELOAD=0 spark-silver` | 1–5 min | 0 | Oui, upsert clé | MinIO, Bronze |
| Incidents batch Gold | `run --rm spark-student2-gold-incidents` | 1–5 min | 0 | Oui, upsert/dédup | Streaming incidents Hudi ou données déjà écrites |
| KPI | `run --rm spark-student2-gold-kpi` | 1–5 min | 0 | Oui, upsert | Silver, incidents |
| ML train | `run --rm spark-student2-ml` | 5–20 min | 0 | Sauvegarde seule après garde-fous | Silver, incidents |
| Predict | `run --rm spark-student2-predict` | 1–5 min | 0 | Oui, upsert | modèle risk_model_v2 |

## 6. Limites connues
- Jeu entièrement simulé : prudence sur les métriques de modèle.
- Le pipeline Docker, les tables Gold et les métriques ML n'ont pas été exécutés dans cette livraison car Docker Desktop n'était pas démarré.
- Tests : 7 passent, 1 test Spark est marqué/skippé localement car PySpark n'est pas disponible hors conteneur Spark.
- Jeu régénéré localement : 1 316 119 messages, 16 véhicules, du 2026-11-01 au 2026-11-28, 20 événements vérité en phase début.

## 7. Contrat d'intégration
Ne pas changer les chemins S3A, les noms de tables/colonnes, les clés Hudi, les partitions ni le format du contrat JSON sans information explicite aux Étudiants 1/2/3. Le nouveau modèle unique est `risk_model_v2`; `risk_random_forest_v1` reste intact.

- `spark-student2-incidents` est un job **streaming long** : il ne se termine pas normalement et ne doit pas être planifié comme un batch Airflow. Déployer/le lancer comme service continu.
- `spark-student2-gold-incidents` est le job **batch** qui lit/dédup/lit les incidents Hudi : il se termine avec code 0 et doit être planifiable par Airflow après disponibilité des données.
