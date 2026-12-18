# Integration Audit

## Frontières étudiantes

### Étudiant 1

Implémenté:
- simulateur;
- MQTT;
- pont Kafka;
- Bronze streaming;
- Silver batch Hudi;
- contrôle qualité;
- time travel/démonstration.

Preuves: scripts jobs et README.

### Étudiant 2

Implémenté:
- détection Streaming;
- incidents Hudi;
- KPI Hudi;
- risques Hudi;
- Spark SQL;
- MLlib.

Limites:
- les fenêtres glissantes auxiliaires ne sont pas intégrées directement au script incident principal;
- le rechargement du modèle n’est pas réellement exécuté avant le script prédiction;
- l’optimisation ML dispose de garde-fous mais aucun modèle final n’est confirmé.

### Étudiant 3

Non implémenté dans le dépôt:
- aucun DAG Airflow;
- aucune configuration Grafana;
- aucune API backend;
- aucun frontend/dashboard;
- aucune alerte automatisée.

## Contrats

Le contrat JSON confirme les champs essentiels. Les noms utilisés par Silver correspondants ont été vérifiés dans `silver_ingest.py`.

## Matrice d’intégration

| Source | Produit | Consommateur réel | Statut |
|---|---|---|---|
| Simulator/MQTT | Kafka | Bridge/Bronze | Implémenté |
| Kafka | Bronze Parquet | Silver | Implémenté mais ancien conteneur en échec |
| Bronze | Silver Hudi | ML/Gold/SQL | Implémenté |
| Silver | Incident Streaming | Gold incidents | Implémenté |
| Silver/Incidents | KPI | Gold KPI | Implémenté |
| Silver/Incidents | RandomForest | Gold risque | Implémenté avec limites |
| Gold | SQL | Étudiant 3 | Prévu par contrats, pas de dashboard |
| Gold | Grafana | Non disponible | Non implémenté |
| Gold | API | Non disponible | Non implémenté |

## Tests d’intégration

- Audit Hudi réalisé.
- Audit integration réalisé.
- Validation historique réalisée selon les journaux.
- Streaming live réalisé lors d’une session précédente.
- Redémarrage Streaming confirmé partiellement.
- Modèle prédiction Hudi réalisé.
