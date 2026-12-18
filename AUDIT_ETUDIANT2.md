# Audit technique — Partie Étudiant 2

Date: 2026-12-08

## Résumé

Le projet passe les audits Docker, Kafka, Hudi, Gold, SQL et ML essentiels. Deux anomalies ont été corrigées:

1. Les seuils Streaming étaient initialement fondés sur un pas supposé de 30 secondes. Ils utilisent désormais la différence réelle des timestamps événements.
2. Les labels ML étaient associés au jour courant, avec features du même jour complet. Le pipeline utilise maintenant les features du jour D pour prédire une panne du jour D+1.

## Streaming

Validations réalisées:

- Kafka, MinIO, Mosquitto et MinIO init sont opérationnels.
- Publication réelle de deux messages identiques dans `temperature_transport`.
- Le second même `msg_id` n'a produit qu'une seule mesure valide dans le micro-batch.
- Création/lecture du checkpoint `s3a://checkpoints/student2_incidents/`.
- Création de la table d'état Hudi `s3a://gold/incident_state/`.
- Arrêt puis redémarrage de l'application avec le même checkpoint confirmés par les journaux Spark.

Non entièrement validés:

- Fenêtre glissante visuelle complète en longue durée.
- Débordement événement retardé dans une fenêtre fermée.
- Fermeture d'incident après plusieurs micro-batches live.
- Sortie de reprise Kafka après un arrêt prolongé sans nouveaux messages.

## Tables Gold

Audit Hudi réel:

- `silver_mesures`: 160462 lignes, 160462 clés distinctes, 0 doublon.
- `gold_incidents_trajet`: 113 lignes, 113 clés distinctes, 0 doublon.
- `gold_kpi_quotidien`: 56 lignes, 56 clés distinctes, 0 doublon.
- `gold_risque_panne`: 24 lignes, 24 clés distinctes, 0 doublon.

Clés utilisées:

- Incidents: `incident_id`.
- KPI: `date,id_vehicule`.
- Risque: `id_vehicule,date_prediction`.

Partitions configurées:

- Incidents: `date`.
- KPI: `date`.
- Risque: `date_prediction`.

Persistance MinIO vérifiée:

- Incidents: 3.0 MiB.
- KPI: 6.0 MiB.
- Risque: 1.7 MiB.
- Checkpoint Streaming: 1.5 MiB.

## Machine Learning

Fuites potentielle corrigée:

- Ancien pipeline: label du jour D avec toutes les features du jour D, donc leak temporel pour prédire après coup.
- Ancien jeu de test: 16 observations, 8 positives et 8 négatives.
- Résultat `100 %` initial observé sur ce jeu trop petit et fortement déséquilibré seulement en apparence.

Pipeline corrigé:

- Features: jour D.
- Label: panne commençant le jour D+1.
- Entraînement: features D jusqu'au 5 novembre 2026.
- Test: features D des 6 et 7 novembre 2026.
- Variables: moyenne, écart-type, pente, porte, arrêt GRP, ancienneté.
- `id_vehicule` exclu.

Résultats recalculés:

- Accuracy: 0.75
- Precision pondérée: 0.875
- Recall pondéré: 0.75
- AUC: 0.8333333333333334

Limites:

- Un test limité à deux jours reste sensible à la date et aux 8 véhicules.
- Les scénarios sont structurés, reproductibles et potentiellement faciles à reconnaître.
- Un modèle externe ou une grille temporelle à plusieurs années est nécessaire pour une évaluation industrielle.

## Intégration Étudiant 3

Lecture Hudi vérifiée:

- `gold_incidents_trajet`: 113 lignes.
- `gold_kpi_quotidien`: 56 lignes.
- `gold_risque_panne`: 24 lignes.

Les trois tables sont accessibles via Spark SQL temporaire. Les requêtes sont présentes dans `jobs/student_2/sql/`.

## Docker

Validé:

- Kafka 3.7.0.
- Spark 3.5.1.
- Hudi 0.15.0.
- Hadoop AWS 3.3.4.
- AWS SDK 1.12.262.
- Java dans le conteneur Spark: 11.0.22.
- NumPy installé uniquement pour le service Spark ML.
- Compose combiné validé avec `docker compose config --quiet`.
- Aucun changement des services Étudiant 1.

## Commandes

```bash
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-silver
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-kpi
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-hudi
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-integration
```
