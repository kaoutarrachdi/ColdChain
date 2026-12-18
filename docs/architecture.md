# Architecture globale

```mermaid
flowchart LR
  SIM[Simulateur / GeoLife] --> MQTT[Mosquitto]
  MQTT --> BR[Bridge MQTT-Kafka]
  REPLAY[Rejeu JSONL] --> K[Kafka]
  BR --> K
  K --> B[Bronze Parquet / MinIO]
  B --> S[Silver Hudi]
  K --> I[Détection streaming / incidents Hudi]
  S --> G[Gold KPI et incidents]
  S --> ML[MLlib train / scoring]
  I --> G
  G --> R[Gold risque Hudi]
  S --> PUB[Publication snapshots JDBC]
  G --> PUB
  R --> PUB
  PUB --> PG[PostgreSQL présentation]
  PG --> GF[Grafana]
  AF[Airflow LocalExecutor] -->|DockerOperator| SP[Spark jobs isolés]
  SP --> B
  SP --> S
  SP --> G
  SP --> ML
  SP --> PUB
```

Apache Hudi/MinIO restent la source de vérité analytique; PostgreSQL est une projection remplaçable pour Grafana, pas un remplacement du Lakehouse. Le Kafka et le MQTT actuels utilisent des modes de laboratoire (PLAINTEXT / anonyme) et doivent rester sur un réseau local isolé.

Les deux Compose existants sont inclus par le point d'entrée global [docker-compose.yml](../docker-compose.yml). Les jobs Spark batch gardent le profil `jobs` afin qu'un `up` global ne lance pas toutes les tâches en concurrence. Airflow utilise un LocalExecutor et démarre des conteneurs Spark avec DockerOperator sur le réseau Compose.

## Limites de conception

- Airflow dépend de l'accès au socket Docker; son scheduler est donc un composant hautement privilégié.
- Le dashboard n'est rafraîchi qu'après exécution du publisher; aucune API temps réel n'est ajoutée.
- Les positions affichées sont celles réellement présentes en Silver. Les limites GPS et la qualité GeoLife dépendent de la source réellement rejouée.
- L'architecture Compose et les mappings sont ajoutés, mais leur démarrage doit encore être validé avec un Docker Desktop disponible.