# Machine Learning Audit

## Dataset réel

- 8 véhicules: V001 à V008.
- 64 observations journalières D+1 observées dans le script optimisé.
- 9 dates: 2026-11-01 à 2026-11-07 puis 2026-12-08/09.
- 29 incidents `arret_grp`, 37 portes, 59 hors plage dans l’audit optimisé.

## Cible

Le label est correctement défini comme `arret_grp` commençant en D+1, associé au véhicule. Les features du jour D ou antérieures sont jointes avec `feature_date`. Les incidents de porte ou température ne sont pas intégrés au label.

## Découpage réel optimisé

- Train: 2026-11-01 à 2026-11-05, 40 lignes, 20 positives/20 négatives.
- Validation: 2026-11-06, 8 lignes, 4 positives/4 négatives.
- Test: 2026-11-07, 2026-12-08, 2026-12-09, 16 lignes toutes négatives.

## Problème bloquant

Le test final ne contient aucune panne positive. Il ne permet pas d’évaluer:
- Recall panne;
- Precision panne;
- F1 panne;
- ROC-AUC;
- PR-AUC;
- Matrice de confusion significative.

Le script `train_model_optimized.py` implémente correctement un garde-fou et bloque la sauvegarde dans cette situation.

## Résultats historiques

- Ancien script same-day: test 16 lignes, 8 positives/8 négatives, accuracy 1.0 initialement observée puis remesurée à 0.75 après correction D+1.
- Dernière métrique corrigée D+1 simple: accuracy 0.75, precision 0.875, recall 0.75, AUC 0.8333.
- Ces chiffres ne doivent pas être présentés comme une validation robuste avec le script optimisé.

## Features

Features existantes:
- température moyenne/min/max/écart-type/amplitude/pente;
- taux, compteur, fréquence porte;
- durée et ratio GRP;
- hors plage;
- ancienneté;
- jour de semaine;
- historiques J-1/J-2/J-3;
- tendances sur 3 jours.

Points forts:
- `id_vehicule` exclu.
- Historique strictement antérieur.
- Aucun incident D+1 dans les features.

Limites:
- Certaines durées sont estimées à 30 secondes.
- Trop peu de jours indépendants.
- Les véhicules suivent des scénarios fixes, donc les performances peuvent apprendre des motifs de simulation.
- Aucun codage produit visible dans les features finales enrichies, sauf le ratio frais.

## Modèles

Scripts disponibles:
- RandomForest;
- GBT;
- LogisticRegression;
- DecisionTree;
- LinearSVC.

Aucune comparaison optimisée n’a atteint une validation test indépendante complète.

## Sauvegarde

- Ancien modèle `risk_random_forest_v1` observé comme répertoire existant.
- `risk_model_v2` n’a pas été confirmé comme modèle sauvegardé.
- `risk_model_optimized_v2` n’a pas été confirmé.
- Le script optimisé bloque la sauvegarde si test_labels != 2.

## Recommandation

Collecter plus de jours réels ou de rejous, surtout avec plus d’événements panne. Ajouter au moins une classe positive dans train, validation et test. Ne pas augmenter artificiellement les étiquettes.

## Mise à jour 2026-12-13 — 28 jours / 16 véhicules

- Jeu réel: 448 observations, 256 train, 80 validation, 112 test.
- Split: train 2026-11-01→16; validation 2026-11-17→21; test 2026-11-22→28.
- Les 16 véhicules sont présents dans tous les splits.
- Validation: 100 % pour les quatre familles testées avec matrices `[[40,0],[0,40]]`.
- Test Random Forest retenu: accuracy 92.8571 %, précision panne 85.7143 %, rappel panne 100 %, F1 92.3077 %, ROC-AUC 92.0410 %, PR-AUC 80.5152 %, seuil 0.08, matrice `[[56,8],[0,48]]`.
- La validation parfaite confirme un possible surapprentissage à la structure du simulateur, pas une garantie de généralisation.
- Correction nécessaire: sauvegarder le seuil en String et le relire en Float avant inférence.
- Objectif >95 % non atteint honnêtement sur le test actuel.

## Comparaison étendue du test

- GBT 40 itérations, depth 5: accuracy 92.8571 %, PR-AUC 85.7143 %, ROC-AUC 93.7500 %.
- GBT 60 itérations, depth 4: mêmes métriques test que GBT 40; seuil validation 0.04.
- Random Forest 200, depth 10: PR-AUC 82.9523 %, ROC-AUC 92.4479 %.
- Logistic L2/L1: accuracy 92.8571 %, rappel panne 100 %, F1 92.3077 %, sans amélioration du test au-dessus de 95 %.

## Validation finale des artefacts

- Dernier log `jobs/ml_job.log`: sauvegarde du modèle, seuil 0.08, rechargement du modèle et recalcul des métriques observés.
- Avant/après rechargement: accuracy 92.8571 %, précision panne 85.7143 %, rappel 100 %, F1 92.3077 %, ROC-AUC 92.0410 %, PR-AUC 80.5152 %, matrice identique.
- `jobs/ml_report.json`: `model_saved=true`.
- Le code de sortie du dernier relancement synchrone n'a pas été capturé dans un fichier vérifiable dans cette session; il ne doit pas être présenté comme une preuve supplémentaire.
