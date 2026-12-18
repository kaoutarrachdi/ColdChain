# Machine learning et scoring

L'ingénierie des variables existante calcule statistiques thermiques, dérive, taux d'ouverture, ratio d'arrêt du groupe, ancienneté, variables retardées et historique; `id_vehicule` n'est pas utilisé comme feature. Les labels sont construits pour la prédiction temporelle d'incident du lendemain. Le script optimisé compare plusieurs estimateurs, utilise des fenêtres chronologiques train/validation/test, pondère les classes et enregistre matrices de confusion, accuracy, précision/rappel/F1, ROC-AUC et PR-AUC quand les deux classes existent.

Le scoring est exécuté par `predict_risk.py` et upsert les scores dans `s3a://gold/gold_risque_panne/`. Le dashboard lit cette table après publication.

## Résultats et interprétation

Les preuves conservées avant cette session reportent un jeu synthétique de 448 observations : accuracy test 92,86 %, précision incidents 85,71 %, rappel 100 %, matrice `[[56, 8], [0, 48]]`. Il ne s'agit pas d'une validation indépendante de véhicules : tous les véhicules se recouvrent entre les périodes. Aucune promesse de seuil >95 % n'est donc faite. Les métriques fraîches d'entraînement sont dans `jobs/ml_report.json` après un run réel; le rapport courant est résumé sous `reports/final_project_audit/ml_performance_report.md`.

Le DAG hebdomadaire entraîne un candidat isolé et applique des gardes sur les métriques de test ainsi qu'une comparaison PR-AUC avec le modèle actif. Une validation réelle de la copie versionnée reste requise; seuils et politique de promotion ne remplacent pas une validation métier.