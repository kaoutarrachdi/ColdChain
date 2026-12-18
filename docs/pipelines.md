# Pipelines de données

## Ingestion

Le simulateur produit les messages du contrat JSON. Le bridge MQTT→Kafka publie le flux sur `temperature_transport`; le bridge JSONL est réservé au rejeu reproductible. `bronze_ingest.py` utilise Structured Streaming, conserve la charge brute et les métadonnées Kafka, partitionne les Parquet par `date` et persiste son checkpoint sous `s3a://checkpoints/bronze_temperature/`.

## Silver

`silver_ingest.py` lit Bronze, valide les champs, retire les duplications par `msg_id`, filtre les températures hors limites physiques, enrichit `t_min`, `t_max`, `hors_plage`, puis upsert Hudi Copy-on-Write par `id_vehicule,ts`, partition `date`. Par défaut, le watermark d'ingestion permet le traitement incrémental. `BACKFILL=1` avec `START_DATE` et `END_DATE` rejoue les partitions d'événement demandées sans watermark global; Hudi rend le replay idempotent sur la clé métier.

## Incidents et Gold

Le job streaming étudiant 2 applique son watermark et son état par véhicule, écrit les incidents Hudi; les jobs Gold existants produisent les KPI quotidiens. Pour un backfill historique, `rebuild_incidents_from_silver.py` reconstruit les épisodes de Silver avec les IDs stables et upsert la table Hudi sans toucher au checkpoint Kafka. Le scoring utilise `predict_risk.py` et écrit `gold_risque_panne`.

## Publication Grafana

`publish_dashboard.py` lit les snapshots Hudi et les remplace dans PostgreSQL via JDBC. Les credentials de base de présentation sont injectés depuis les variables Airflow chiffrées par Fernet. Si une table Gold n'a pas encore été créée, elle est ignorée; une table Silver absente est une erreur. La couche PostgreSQL est reconstruisible et ne doit pas servir de source pour Spark.

## Reprise et idempotence

Relancer les jobs Hudi existants utilise leurs clés d'upsert. Ne pas supprimer les checkpoints de Bronze pour une reprise normale. Un reset complet reste une opération destructive à exécuter explicitement via les instructions du README.