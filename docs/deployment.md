# Déploiement local intégré

## Prérequis

- Docker Desktop récent avec Compose v2 (la fonctionnalité Compose `include` est requise), ressources suffisantes pour Kafka, Spark, Airflow et Grafana.
- Python 3.10+ avec dépendances de `requirements.txt` pour simulateur/bridge/tests.
- `.env` local, jamais committé. Copier `.env.example`, remplacer chaque valeur `change-me`, générer une clé Fernet valide et définir un secret web aléatoire. Utiliser des mots de passe alphanumériques ou encoder les caractères URI réservés pour les connexions Airflow.

## Démarrage

À la racine du dépôt :

```powershell
Copy-Item .env.example .env
# Modifier .env avant de poursuivre; générer les clés/secrets localement.
docker compose build bridge-mqtt-kafka spark-runtime airflow-init airflow-webserver airflow-scheduler grafana
docker compose up -d --wait
docker compose ps -a
```

Le démarrage global lance Mosquitto, Kafka, le bridge MQTT→Kafka existant, MinIO, PostgreSQL, Airflow et Grafana. Les services de jobs Spark déclarés dans le Compose historique ont le profil `jobs`; les DAGs lancent leurs conteneurs Spark à la demande. Pour un parcours manuel, ciblez explicitement les services existants via `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm <service>`.

Lancer ensuite le bridge et le simulateur selon les sections 3/8bis du README. Airflow est à `http://127.0.0.1:8080`, Grafana à `http://127.0.0.1:3000`. Démarrer le pipeline Silver/Gold initial avant d'attendre un scoring valide.

## Arrêt et persistance

`docker compose down` conserve les volumes. `docker compose down -v` détruit PostgreSQL, Grafana et métadonnées; ne pas l'utiliser comme une reprise normale. Les données Hudi et checkpoints MinIO utilisent les volumes/services existants et persistent indépendamment.

## Limites de sécurité

Les identifiants de démonstration existants, MQTT anonyme, Kafka PLAINTEXT et le socket Docker ne sont acceptables que pour un labo local isolé. Pour un environnement partagé, ajouter TLS/authentification, gestion de secrets et exécuteur Airflow isolé avant toute exposition réseau.