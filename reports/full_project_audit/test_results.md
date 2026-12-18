# Test Results

## Tests réellement exécutés dans les journaux/état observé

### Infrastructure

- Docker Compose ingestion démarré.
- Kafka, Mosquitto, MinIO observés Up.
- Kafka init/minio init observés Exited (0).
- Topic `temperature_transport` observé avec 3 partitions.
- MinIO API/Console configurés sur 9010/9011.

### Bronze/Silver

- Bronze: 16 MiB/683 objets observés.
- Silver: 15 MiB/54 objets observés.
- Silver audit: 160462 lignes, clés distinctes, 0 doublon.
- Contrôle Silver décrit comme PASS dans les journaux précédents.

### Gold

- Incidents: 113 lignes, 113 clés, 0 doublon.
- KPI: 56 lignes, 56 clés, 0 doublon.
- Risk: 24 lignes, 24 clés, 0 doublon lors des audits précédents.
- Gold risk actuel observé: 8.6 MiB/96 objets.

### Streaming

- Test live précédent: publication de deux messages identiques, batch avec 1 mesure valide.
- Checkpoint student2 observé: 1.5 MiB/51 objets.
- Validation historique: 70 intervalles vérifiés auparavant.
- Le conteneur Bronze récent est Exited 255 avec erreur Kafka bootstrap URL; il n’est pas actuellement prouvé actif.

### ML

- Le modèle simple corrigé D+1 a produit accuracy 0.75, precision 0.875, recall 0.75, AUC 0.8333.
- L’ancien test same-day avait auparavant produit 1.0, mais il est considéré comme leak/jeu insuffisant.
- L’audit optimisé a produit 64 observations: 40 train, 8 validation, 16 test.
- Train 20 positives/20 négatives.
- Validation 4 positives/4 négatives.
- Test 16 négatives uniquement.
- `TRAINING_BLOCKED` a été écrit; aucun modèle optimisé n’a été sauvegardé comme suite valide.

### Intégration

- Audit integration Hudi: 113 incidents, 56 KPI, 24 risques lus.
- Vues Spark SQL temporaires créées.
- Répartition incidents/KPI/risk observée.

## Tests non exécutés dans cette audit

- Bout en bout nouveau MQTT→Kafka→Bronze→Silver depuis une nouvelle simulation.
- Streaming avec redémarrage complet dans la session actuelle.
- API HTTP backend.
- Dashboard Grafana.
- Airflow DAGs.
- Rechargement réel du meilleur modèle optimisé.
- Modèles GBT/GBT/LR/DT comparés sur test final indépendant avec deux classes.

## Statut

- Faits solides: données historiques Silver/Gold et versions techniques.
- Problèmes: modèle final ML non validé, Bronze exécuteur et Étudiant 3 non implémentés.
