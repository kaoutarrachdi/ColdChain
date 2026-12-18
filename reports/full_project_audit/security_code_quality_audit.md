# Security and Code Quality Audit

## Secrets

- MinIO credentials default `minioadmin/minioadmin123` are present in Compose and scripts.
- `.env.example` documents these values; no real secret is expected to be committed.
- Aucune authentification Kafka/MQTT n’est activée.
- Mosquitto utilise anonymous access.

Impact:
- Acceptable pour laboratoire local.
- Risque élevé si Docker Compose est exposé sur un réseau professionnel.

## Docker

- Aucun healthcheck.
- Aucun restart policy.
- Aucun contrôle de ressources.
- Ports exposés sur toutes interfaces par défaut.
- Kafka sans sécurité SASL/TLS.
- MinIO HTTP sans TLS dans le réseau local.

## Exceptions

Exemples:
- Silver catch broad `except Exception` pour charger la table Hudi.
- KPI catch broad `except Exception` pour créer des nombres d’incidents à zéro.
- Streaming catch broad `except Exception` pour initialiser un état vide.

Impact:
- Les erreurs peuvent être transformées en données sans incident.
- Les scripts doivent logger l’erreur exacte au lieu de simples compteurs/par défaut silencieux.

## Qualité ML

- `train_model.py` contient un ancien pipeline D+1.
- `train_model_v2.py` effectue un split chronologique avec seuil.
- `train_model_optimized.py` possède les garde-fous les plus stricts.
- Plusieurs scripts ML proches créent une dette de maintenance avec trois versions.
- `predict_risk.py` charge `risk_model_v2`, distinct du modèle optimisé `risk_model_optimized_v2`, ce qui nécessite une coordination explicite.

## Qualité code

Points positifs:
- Dossiers séparés streaming/gold/ml/tests/sql.
- Reproductibilité via seed.
- Pas d’identifiant véhicule dans les features avancées.

Points faibles:
- Duplication de configurations Spark.
- Importations ML mixtes.
- Pas de tests pytest complets exécutables par défaut.
- Pas de logs structurés JSON.
- Pas de suivi MLflow.
- Pas de fichier de configuration centralisé pour seuils et chemins.

## Tests

- Tests unitaires incident_core locaux disponibles.
- Audits Hudi/ML/integration disponibles en Docker.
- Aucun test API/dashboard.
- Aucun test sécurité automatisé.
