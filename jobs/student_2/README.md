# Partie Étudiant 2 — Chaîne du froid

## Modules

- Streaming: détection des dépassements, portes longues, arrêts GRP, watermark et checkpoints.
- Gold: `gold_incidents_trajet`, `gold_kpi_quotidien`, `gold_risque_panne`.
- MLlib: VectorAssembler + StandardScaler + RandomForestClassifier.
- SQL: requêtes pour Grafana sans dépendance à Airflow.

## Exécution

```bash
# infrastructure
docker compose -f docker-compose.ingestion.yml up -d

# streaming incidents
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents

# validation historique
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-validate-stream

# KPI
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-kpi

# MLlib
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml
```

## Paramètres configurables

- `TEMP_INCIDENT_MINUTES` : durée minimale hors plage.
- `DOOR_INCIDENT_MINUTES` : durée minimale porte ouverte.
- `GRP_INCIDENT_MINUTES` : durée minimale arrêt du groupe.
- `INCIDENT_AVAILABLE_NOW` : déclenchement available-now pour un rejet historique.

## Tables Hudi

- `s3a://gold/gold_incidents_trajet/`
- `s3a://gold/gold_kpi_quotidien/`
- `s3a://gold/gold_risque_panne/`
- Modèle: `s3a://gold/models/risk_random_forest_v1`
- Checkpoint: `s3a://checkpoints/student2_incidents/`

## Découpage ML

Entraînement : 1–5 novembre 2026. Test : 6–7 novembre 2026. L’identifiant véhicule n’est pas une variable du modèle.
