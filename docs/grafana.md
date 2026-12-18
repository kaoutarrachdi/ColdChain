# Grafana et alertes

Le dashboard est provisionné automatiquement depuis [grafana/dashboards](../grafana/dashboards/coldchain-overview.json) et sa datasource PostgreSQL depuis [grafana/provisioning](../grafana/provisioning). PostgreSQL est alimenté par les tables Hudi via le job JDBC; les tables de présentation sont des snapshots remplaçables.

Le dashboard inclut les véhicules, volumes de mesures, incidents, conformité, risque moyen, température avec limites par produit, dernières coordonnées GPS, incidents et scores de risque. Le filtre véhicule et la période Grafana permettent l'exploration. Les coordonnées ne sont visibles que si `lat`/`lon` sont présentes dans les données.

Le nombre de trajets et le rapprochement risque prédit/incidents réalisés sont volontairement absents : Silver n'a pas d'identifiant/règle de segmentation de trajet, et la table Gold ne définit pas de protocole de matching prédiction-incident. Un compteur par véhicule/jour ou une jointure naïve présenterait une métrique trompeuse.

Les règles provisionnées couvrent dépassement thermique, porte ouverte, arrêt du groupe froid, risque `ELEVE` et fraîcheur d'ingestion. Ces règles évaluent PostgreSQL; elles ne peuvent pas alerter sur des tables jamais publiées. Pour recevoir une notification externe, configurer un Contact point et une Notification policy dans Grafana et y stocker les identifiants hors du dépôt.

État : provisioning et requêtes livrés; disponibilité de la datasource, compatibilité du schéma des résultats, affichage, alertes et notifications restent à valider après démarrage Docker. Consulter [reports/final_project_audit/test_results.md](../reports/final_project_audit/test_results.md).