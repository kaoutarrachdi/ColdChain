# État d'implémentation

Les statuts de validation runtime seront mis à jour uniquement après exécution réelle.

| Livrable | État initial | État après changements du dépôt | Limite de validation |
|---|---|---|---|
| Simulateur, MQTT/Kafka, Bronze/Silver | PARTIELLE / preuves historiques | PARTIELLE, inchangés | Docker indisponible pour le test E2E courant. |
| Incidents, Gold, ML | PARTIELLE / preuves historiques | PARTIELLE, jobs existants réutilisés | Pas de service Spark/MinIO courant; généralisation ML non démontrée. |
| DAG conformité quotidien | ABSENTE | PARTIELLE (implémentation ajoutée) | Exécution Airflow bloquée sans Docker et données actives. |
| DAG retraining hebdomadaire | ABSENTE | PARTIELLE (stage candidat + garde de promotion ajouté) | Comparaison et copie d'artefacts à confirmer sur MinIO réel. |
| DAG backfill | ABSENTE | PARTIELLE (rejeu Bronze par date ajouté) | Silver reste à exécuter contre Hudi/MinIO réel; Gold/ML recalculent les données disponibles. |
| Dashboard Grafana + PostgreSQL | ABSENTE | PARTIELLE (provisioning et publication ajoutés) | Requêtes et rendu non vérifiés sans Grafana/PostgreSQL démarrés. |
| Nombre de trajets et risque prédit vs incidents réels | ABSENTE | ABSENTE | Le contrat Silver n'a pas d'identifiant/règle de trajet ni de table de rapprochement sans fuite. Non simulé dans le dashboard. |
| Compose intégré | ABSENTE | PARTIELLE (point d'entrée global ajouté) | Compatibilité Compose `include` et healthchecks nécessitent Docker Compose récent; non démarrés. |
| Tests unitaires | VALIDÉE historiquement | VALIDÉE (10 passed, 1 skipped) | Exécutés après changements; le test Spark dépendant reste skipped hors conteneur. |
| Syntaxe Python et JSON Grafana | — | VALIDÉE | `compileall` code 0; dashboard JSON parse. |
| Configuration Compose globale | — | VALIDÉE (configuration) | `docker compose ... config --quiet` code 0; le démarrage du daemon reste BLOQUÉ. |

Les fichiers et preuves de test finaux figurent dans `test_results.md`, `integration_report.md`, `ml_performance_report.md` et `remaining_issues.md`.