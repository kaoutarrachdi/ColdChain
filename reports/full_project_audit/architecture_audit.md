# Architecture audit

## Architecture réelle

```mermaid
flowchart LR
  SIM[Simulator] --> MQTT[Mosquitto]
  MQTT --> BRIDGE[MQTT to Kafka]
  REPLAY[historique.jsonl] --> BRIDGE2[jsonl to Kafka]
  BRIDGE --> K[Kafka temperature_transport]
  BRIDGE2 --> K
  K --> BRONZE[Bronze Spark Streaming]
  BRONZE --> MINIOB[(MinIO bronze)]
  MINIOB --> SILVER[Silver batch Hudi]
  SILVER --> MINIOS[(MinIO silver)]
  MINIOS --> STREAM[Incident streaming Student 2]
  STREAM --> GOLDI[(gold_incidents_trajet)]
  MINIOS --> KPI[Gold KPI batch]
  GOLDI --> KPI
  KPI --> GOLDK[(gold_kpi_quotidien)]
  MINIOS --> ML[Spark MLlib]
  GOLDI --> ML
  ML --> GOLDP[(gold_risque_panne)]
  GOLDI --> SQL[Spark SQL files]
  GOLDK --> SQL
  GOLDP --> SQL
```

## Architecture documentée mais non implémentée

```mermaid
flowchart LR
  SQL --> AIRFLOW[Airflow DAGs - absent]
  SQL --> GRAFANA[Grafana dashboards - absent]
  GOLDP --> API[Backend/API - absent]
  API --> UI[Frontend - absent]
```

## Composants réels

- Mosquitto: écoute MQTT sur 1883.
- Kafka: broker 9092 externe/29092 interne, 3 partitions observées.
- MinIO: API 9010, console 9011.
- Spark: image 3.5.1, jobs local[2].
- Hudi: 0.15.0.
- S3A: Hadoop AWS 3.3.4.

## Forces

- Séparation Silver/Gold.
- Checkpoints distincts Bronze et Student 2.
- Clés Hudi cohérentes.
- Reproductibilité des fichiers historiques.
- Isolation des scripts jobs par responsabilité.

## Faiblesses

- Pas de healthchecks Docker.
- Pas de restart policy.
- Aucun `depends_on` conditionnel réel.
- Pas de service API/dashboard.
- Pas de catalogue persistant table/couche au-delà des chemins Hudi.
- Les volumes Ivy ne sont pas réutilisés uniformément.
- Aucun service Spark SQL permanent.
- Les noms de réseau peuvent changer selon le nom du dossier.

## Incohérences architecture/documentation

- README annonce 3 partitions, ce qui était vrai après modification mais pas lors du premier démarrage observé.
- Plusieurs services Docker sont définis mais aucun log final ne prouve leur cycle complet aujourd'hui.
- Le dashboard est décrit comme possible via des vues Spark temporaires, mais aucune source JDBC/Thrift ne relie Grafana.
- Le Bronze a été observé hors service avec status Exited 255.
