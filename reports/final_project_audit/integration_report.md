# Rapport d'intégration

| Étudiant / domaine | Statut | État technique constaté |
|---|---|---|
| Étudiant 1 — simulation/MQTT/Kafka/Bronze/Silver | PARTIELLE | Implémenté et rapports historiques probants; aucune exécution fraîche possible dans l'audit à cause du daemon Docker indisponible. Ajout minimal des bornes de date/backfill à Silver. |
| Étudiant 2 — streaming, Gold, ML | PARTIELLE | Implémenté, tests purs enregistrés et pipeline ML documenté; validation runtime non fraîche, résultat ML synthétique avec recouvrement véhicules. Jobs préservés. |
| Étudiant 3 — Airflow | PARTIELLE | Trois DAGs, image Airflow, LocalExecutor, PostgreSQL et DockerOperator ajoutés; aucun DAG n'a pu être chargé/exécuté dans Airflow ici. |
| Grafana / présentation | PARTIELLE | PostgreSQL, publisher JDBC, datasource, dashboard et règles provisionnés; non démarrés/non interrogés. |
| Compose global | PARTIELLE | Entrée globale avec includes et volumes persistants ajoutée; Compose `include` et healthchecks nécessitent une validation locale avec Compose v2 récent. |

Pas de bout en bout frais confirmé. La chaîne n'est donc pas déclarée complètement VALIDÉE.