# Rapport d'amélioration ML — ColdChain

## 1. Décision préalable
Aucune exécution Spark n'a pu être réalisée dans cette session: Docker Desktop n'était pas disponible (`dockerDesktopLinuxEngine` absent). Par conséquent, aucune métrique finale ni aucun modèle MinIO n'est affirmé ou fabriqué. Le rapport distingue les livrables vérifiés du code des résultats qui exigent une exécution sur Docker.

## 2. Audit du pipeline existant
- Le pipeline existait en RandomForest uniquement, avec 100 arbres, profondeur 8, 6 features.
- `id_vehicule` était déjà exclu.
- Les labels étaient anti-fuite D→D+1 dans `label_generation.py`.
- Le découpage existant était fixe: train jusqu'au 2026-11-05 et test à partir du 2026-11-06.
- Le test était limité à deux jours et ne contenait donc pas assez de véhicules/périodes pour établir une robustesse hors échantillon.
- Les scripts existants n'affichaient pas les nulls, doublons, comptes exacts D+1 par split, matrices de confusion, métriques par classe ou AUC-PR.
- Le poids des classes n'était pas géré et aucun seuil autre que la prédiction native n'était testé.

## 3. Amélioration appliquée
- Feature D: statistiques journalières température min/moyenne/max/écart-type/amplitude/pente.
- État portail: taux, nombre et fréquence d'ouverture.
- État groupe: taux et nombre d'arrêts.
- Qualité thermique: hors-plage et ancienneté.
- Calendrier: jour de semaine.
- Historique strictement antérieur D-1, D-2 et D-3.
- Tendance à 3 jours, historique porte/groupe à 3 jours.
- Identifiant véhicule exclu.
- Aucun champ D+1 n'entre dans les features.

## 4. Modèles comparés dans le nouveau script
RandomForest, GBT, LogisticRegression, DecisionTree et LinearSVC. Chaque candidat reçoit StandardScaler (où adapté), gestion d'un poids de classe positive calculé sur le train, sélection temporelle train/validation/test, seuil optimisé sur F1 du jeu de validation et évaluation finale indépendante.

## 5. Critères de sauvegarde
Le nouveau modèle n'est écrit dans `s3a://gold/models/risk_model_v2` que si toutes les comparaisons anciennes du script montrent une amélioration ou stabilité simultanée sur accuracy, précision de panne, rappel de panne et AUC-ROC. Il ne remplace jamais `risk_random_forest_v1`.

## 6. Tableau avant/après
| Métrique | Ancien modèle | Nouveau modèle |
|---|---:|---:|
| Accuracy | 75 % | À mesurer |
| Precision classe panne | 87,5 % (valeur fournie) | À mesurer |
| Recall classe panne | 75 % | À mesurer |
| AUC-ROC | 83,33 % | À mesurer |
| AUC-PR | Non fourni | À mesurer |
| F1 classe panne | Non fourni | À mesurer |

## 7. Fichiers livrés
- `jobs/student_2/ml/feature_engineering.py`
- `jobs/student_2/ml/train_model_v2.py`
- `jobs/student_2/ml/predict_risk.py`
- `docker-compose.spark.yml`
- Ce rapport.

Le script historique `train_model.py` reste intact afin de préserver l'ancien modèle et permettre la comparaison.

## 8. Commandes PowerShell
```powershell
Set-Location "C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain"
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-ml-deep
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml-v2
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-predict-v2
```

## 9. Si les objectifs >95 % ne sont pas atteints
Le modèle doit être jugé sur le test chronologique, pas sur l'objectif. Les données supplémentaires nécessaires sont: plusieurs mois non artificiels, plusieurs centaines de pannes horaires/journalieres, des véhicules jamais vus, plusieurs conditions climatiques, provenance/âge maintenable du groupe, événements de maintenance, durée cumulative des portes, codes d'erreur du groupe, courant/puissance/tension, mode nuit/jour, charge thermique et événements externes horodatés. La régénération aléatoire ou l'ajout de données faciles est exclu.
