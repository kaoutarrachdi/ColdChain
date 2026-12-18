# Résultats de tests

## Session de finalisation

Les résultats frais seront ajoutés après exécution des commandes de validation. Docker Desktop était indisponible lors de l'audit initial (pipe Linux Engine absent); aucun runtime Airflow, Kafka, MinIO, Spark, PostgreSQL ou Grafana ne peut être déclaré validé sans un nouveau lancement.

| Test | Résultat observé | Statut | Preuve |
|---|---|---|---|
| `python -m pytest -q` | **10 passed, 1 skipped**, code retour 0 | VALIDÉE (tests unitaires) | Dernière exécution après le rebuild batch; le skip demeure Spark-dépendant. |
| `python -m compileall -q bridge jobs simulator airflow/dags` | Code retour 0 | VALIDÉE (syntaxe Python) | Dernière exécution après tous les ajouts. |
| YAML provisioning + JSON dashboard | Parsing réussi | VALIDÉE (syntaxe seulement) | Compose racine, datasource, provider, alertes et dashboard Grafana. |
| `docker compose --env-file .env.example config --quiet` | Code retour 0 | VALIDÉE (configuration seulement) | Compose racine, includes, services et substitutions reconnus par Compose. |
| Connexion au daemon (`docker info`) | Code retour 1 : pipe `dockerDesktopLinuxEngine` absent | BLOQUÉE | L'environnement Docker Desktop/Linux engine n'est pas démarré/disponible. |
| Pipeline complet frais | Non exécuté | BLOQUÉE | Bloqué par l'absence du daemon; aucun démarrage/build n'a été tenté plus loin. |
| Airflow DAGs et DockerOperator | Non exécuté | BLOQUÉE | Nécessite images, daemon, MinIO et données. |
| Grafana provisioning et règles | Non exécuté | BLOQUÉE | JSON vérifié; chargement, datasource, SQL, alertes et rendu nécessitent les services actifs. |

Le premier passage `compileall` a échoué sur une parenthèse dans `coldchain_common.py`; la correction a été appliquée et le second passage est réussi. Cette erreur et sa correction ne sont pas masquées.