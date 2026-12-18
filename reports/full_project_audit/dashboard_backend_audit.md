# Dashboard and Backend Audit

## Backend

Aucun fichier FastAPI, Flask, Django ou serveur HTTP n’existe dans les dossiers principaux ou les scripts Python hors `.venv`.

Faits:
- Aucun endpoint HTTP.
- Aucun schéma API Pydantic/OpenAPI.
- Aucune authentification API.
- Aucun service backend dans Docker Compose.
- Les scripts Spark SQL ne constituent pas une API.

Conclusion: le backend de l’Étudiant 3 n’est pas implémenté.

## Frontend

Aucun dossier frontend, React, Streamlit, HTML de dashboard ou application Grafana n’est présent dans ce dépôt.

Faits:
- Pas de filtres véhicule/date.
- Pas de graphiques.
- Pas de tableaux dynamiques.
- Pas d’alertes frontend.
- Pas d’appel réseau aux données Gold.

Conclusion: aucun dashboard réel n’est disponible dans ce dépôt.

## Grafana

Le projet mentionne Grafana comme projet possible pour l’Étudiant 3, mais aucun fichier Compose, datasource, dashboard JSON ou provisioning n’est présent.

La seule interface réelle observée est MinIO Console.

## Intégration possible

Les fichiers SQL peuvent être consommés après création d’une vue Spark/Hudi ou d’un moteur SQL compatible. Ce dépôt ne fournit pas de Spark Thrift/SQL Server ni de connecteur JDBC Grafana.

## Critères frontend à implémenter

- source Gold incidents;
- source KPI par date/véhicule;
- source risques;
- filtres;
- états chargement/erreur;
- refresh;
- comparaison incidents réels/prédits;
- export CSV/JSON.
