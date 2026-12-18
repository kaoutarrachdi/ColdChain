# Contrat d’intégration Étudiant 3

## Sources accessibles

- Lecture Hudi incidents: `s3a://gold/gold_incidents_trajet/`
- Lecture Hudi KPI: `s3a://gold/gold_kpi_quotidien/`
- Lecture Hudi risques: `s3a://gold/gold_risque_panne/`
- Requêtes: `jobs/student_2/sql/`

## Colonnes de référence

### incidents
`incident_id`, `id_vehicule`, `type_incident`, `date_debut`, `date_fin`, `duree_incident`, `temperature_min`, `temperature_max`, `latitude`, `longitude`, `statut`.

### KPI
`date`, `id_vehicule`, `nombre_mesures`, `temperature_moyenne`, `temperature_min`, `temperature_max`, `duree_depassements_secondes`, `taux_conformite`, `nombre_ouvertures_portes`, `duree_arret_grp_secondes`, `nombre_incidents`.

### risque
`id_vehicule`, `date_prediction`, `score_risque`, `classe_predite`, `niveau_risque`, `version_modele`.

## Mise à jour

- Streaming disponible : service `spark-student2-incidents`.
- KPI : service `spark-student2-gold-kpi`.
- MLlib : service `spark-student2-ml`.
- Les clés Hudi garantissent les upserts sans doublons.

## Grafana

Grafana peut utiliser les vues Spark SQL via un source compatible Spark/Hive ou lire les Parquet Hudi derrière MinIO. Ce contrat ne définit aucune orchestration Airflow ni aucune création de tableau Grafana.
