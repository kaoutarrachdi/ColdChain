# Synthèse d'audit — ColdChain ISSE-15

Audit du dépôt effectué avant toute modification. Les statuts ci-dessous s'appuient sur les tests et journaux déjà présents ; ils ne signifient pas que les services sont démarrés dans cette session.

| Domaine | État | Preuve constatée | Suite retenue |
|---|---|---|---|
| Compose ingestion + Spark | VALIDÉE (configuration) | La vérification `docker compose ... config --quiet` est notée réussie dans l'audit précédent. | Conserver les deux fichiers et ajouter un point d'entrée global. |
| Simulateur reproductible | PARTIELLE | Code de génération, graine, mode JSONL/MQTT, vérité terrain et rejeu GeoLife. Le compte rendu antérieur documente 1 316 119 messages générés, non rejoués dans cette session. | Ne pas altérer le simulateur; distinguer génération et ingestion réellement vérifiée. |
| MQTT/Kafka/bridge | PARTIELLE | Configurations et bridges présents; pas de broker actif vérifiable ici. | Réutiliser les bridges existants; exiger un test runtime frais lorsque Docker fonctionne. |
| Bronze streaming | PARTIELLE | Structured Streaming Kafka→Parquet/MinIO et checkpoint présents; ancien log de job contient aussi une sortie en erreur. | Aucun remplacement; validation runtime à refaire. |
| Silver/Hudi, qualité | VALIDÉE (preuve historique) | Rapport qualité sauvegardé : 164 585 lignes Bronze, 160 462 Silver, aucune clé métier dupliquée ou valeur aberrante en Silver, réconciliation réussie. | Préserver le job et son comportement incrémental. |
| Streaming incidents + Gold KPI/incidents | PARTIELLE | Code de watermark, état et upsert Hudi présent; rapports antérieurs, mais aucune exécution fraîche vérifiable. | Réutiliser les jobs existants. |
| Machine learning | PARTIELLE | Rapport/log antérieur : split temporel 448 lignes, accuracy 92,86 %, précision incidents 85,71 %, rappel 100 %, PR/ROC documentés. Les véhicules se recouvrent entre splits; généralisation non démontrée. | Ne pas annoncer >95 % ni de généralisation hors flotte synthétique. |
| Tests unitaires | VALIDÉE (preuve enregistrée) | `jobs/pytest.exit` vaut 0 et `jobs/pytest.log` rapporte 10 passed, 1 skipped. Ce n'est pas un test E2E. | Réexécuter localement après modifications. |
| Airflow | ABSENTE | Aucun DAG, image ou service Airflow dans le dépôt initial. | Ajouter les trois DAGs demandés, dépendants de Docker et du runtime Spark existant. |
| Grafana / couche de présentation | ABSENTE | Aucun provisioning, datasource, dashboard, alerte ou schéma PostgreSQL initial. | Ajouter provisioning et publication des tables Hudi vers PostgreSQL. |
| Mesure du nombre de trajets / comparaison risque-réel | ABSENTE | Le contrat Silver ne définit pas de trajet et aucune table ne joint une prédiction future à un incident réel. | Nécessite une définition de trajet et une règle d'évaluation sans fuite; aucune métrique proxy n'est présentée comme un fait. |
| Compose global | ABSENTE | Seuls `docker-compose.ingestion.yml` et `docker-compose.spark.yml` existent. | Ajouter un compose racine qui inclut les deux sans les remplacer. |
| Documentation unifiée | PARTIELLE | README, guides étudiants et rapports existent; certaines preuves sont anciennes et divergentes. | Ajouter les guides demandés et signaler les limites/runtime non exécutés. |

## Blocages déterminants

- Docker Desktop/Linux engine est indisponible dans l'environnement audité (pipe Docker Desktop manquant). Il est donc impossible d'affirmer ici un démarrage complet, une lecture actuelle de MinIO, une exécution des DAGs ou une visualisation Grafana.
- Airflow et Grafana étaient réellement absents; les anciennes mentions de handoff ne constituent pas une implémentation.
- La métrique ML est issue de données synthétiques et un split par date ne sépare pas les véhicules. Elle ne démontre ni performance sur véhicules inconnus ni performance en production.

## Décision de préservation

Aucune partie validée des Étudiants 1 et 2 n'est remplacée. Les ajouts se branchent sur leurs chemins Hudi et jobs existants. Tout résultat non exécuté dans cette session restera explicitement PARTIEL ou BLOQUÉ.