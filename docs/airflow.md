# Orchestration Airflow

Image épinglée sur Airflow 2.10.5, LocalExecutor avec PostgreSQL dédié et DAGs versionnés sous [airflow/dags](../airflow/dags). Le scheduler utilise DockerOperator pour soumettre les scripts présents dans l'image `coldchain-spark:3.5.1`; le volume Ivy persistant est partagé avec Compose.

## DAGs

- `coldchain_conformite_quotidien` (05:00 UTC) : présence et fraîcheur Bronze, Silver incrémental, contrôle qualité, détection incidents, Gold incidents/KPI, scoring, publication PostgreSQL, contrôle des snapshots, rapport JSON puis courriel facultatif.
- `coldchain_retraining_hebdomadaire` (lundi 03:00 UTC) : vérifie que Silver et les incidents Gold existent, entraîne un candidat sous un préfixe versionné, lit les métriques de test persistées dans MinIO et ne promeut qu'en mettant à jour le pointeur Airflow vers le candidat si PR-AUC dépasse l'incumbent et que PR-AUC/F1/rappel dépassent les seuils. Les objets de modèle restent versionnés et l'ancienne version reste disponible pour rollback. En cas de métriques absentes, l'opération échoue fermée.
- `coldchain_backfill` (manuel) : paramètres ISO `start_date` et `end_date`, vérifie chaque partition Bronze, rejoue Silver sans watermark sur l'intervalle, reconstruit les épisodes d'incident depuis l'historique Silver avec les mêmes IDs stables, puis rafraîchit KPI/risque et la projection Grafana.

Le backfill repart des fichiers Bronze déjà ingérés; il ne relit pas Kafka et ne supprime pas le checkpoint. Les traitements Gold et ML existants reconstruisent leurs vues sur les données Silver disponibles. Il faut configurer une date/une plage qui existe réellement en Bronze.

## Connexions et variables

Compose provisionne `coldchain_minio` et `coldchain_presentation` par la backend de connexions Airflow. SMTP reste facultatif : créer `AIRFLOW_CONN_COLDCHAIN_SMTP` et la variable Airflow `COLDCHAIN_REPORT_EMAIL`. Les valeurs de promotion `COLDCHAIN_MIN_PR_AUC`, `COLDCHAIN_MIN_F1`, `COLDCHAIN_MIN_RECALL` ont des seuils conservateurs documentés dans `.env.example`; les variables Airflow correspondantes peuvent les remplacer.

Après une modification d'un DAG ou job copié dans l'image, reconstruire `airflow-scheduler`, `airflow-webserver` ou `spark-runtime` selon le fichier modifié. Les logs des conteneurs Spark sont capturés dans les tâches Airflow; les rapports quotidiens sont persistés dans le volume `airflow_logs`.

## Sécurité

Le socket Docker permet de créer des conteneurs et équivaut à un accès privilégié à l'hôte. N'exposer ni Airflow ni cette configuration en production; préférer un executor/agent isolé et un service account limité. Ne jamais committer `.env`.