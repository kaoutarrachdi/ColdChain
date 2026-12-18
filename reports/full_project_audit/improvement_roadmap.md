# Improvement Roadmap

## P0 — Bloquant

### P0.1 Restaurer le pipeline Bronze
- Fichiers: `docker-compose.spark.yml`, `jobs/bronze_ingest.py`.
- Cause: ancien conteneur Exited 255; URL Kafka no resolvable dans un lancement historique.
- Impact: aucune nouvelle mesure ne circule jusqu’au Silver/Gold.
- Solution: vérifier Kafka avant le démarrage; ajouter healthcheck Kafka, dépendance conditionnelle ou retry bootstrap.
- Test: relancer Bronze uniquement après Kafka healthy et vérifier le premier micro-batch.

### P0.2 Obtenir un test ML indépendant avec deux classes
- Fichier: `jobs/student_2/ml/train_model_optimized.py`.
- Cause: le test contient 16 négatifs sans positif.
- Impact: aucune métrique panne réaliste ni sauvegarde optimisée.
- Solution: collecter plus de jours/pannes réelles ou déplacer chronologiquement la frontière sans mélanger les observations; ne pas fabriquer.
- Test: assert train/val/test labels >=2 avant entraînement.

### P0.3 Implémenter ou expliquer explicitement Étudiant 3
- Absence backend/API/dashboard.
- Impact: données Gold non démontrables via une interface utilisateur.
- Solution: créer les services Étudiant 3 ou documenter clairement que la soutenance est limitée au backend Big Data.
- Test: endpoint HTTP et dashboard listant les 56 KPI/24 risques/113 incidents.

## P1 — Important

### P1.1 Healthchecks Docker
- Tous les compose.
- Ajouter Kafka, Mosquitto, MinIO, Spark-ready.
- Test: `docker compose up -d --wait` réussi.

### P1.2 Centraliser les règles ML
- Fichiers ML/train/predict.
- Trois scripts différents peuvent diverger.
- Conserver seulement un pipeline `train_model_optimized.py` et un `predict_risk.py` cohérent.

### P1.3 Valider les IDs incidents/states
- Fichier incident_detection.
- Tester fermeture/réouverture et upserts répétés.

### P1.4 Sécuriser exceptions Hudi
- Jobs Silver/KPI/Streaming.
- Remplacer les catches silencieux par une politique loguée ou défaut visible.

### P1.5 Corriger le poste ressource Spark UI
- Ajouter 4040 publication si nécessaire.
- Définir JVM/NumPy versionné dans une image.

## P2 — Amélioration

- Ajouter API FastAPI/SQL read-only.
- Ajouter Grafana provisionné.
- Ajouter Airflow pour déclencher Silver/KPI/ML.
- Ajouter MLflow ou journalisation de modèle.
- Ajouter tests de non-régression.
- Ajouter vues/bibliothèque SQL enregistrée.
- Ajouter monitoring Kafka lag/MinIO capacity/Spark streaming progress.
