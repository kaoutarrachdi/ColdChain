# Rapport ML final — exécution réelle 2026-12-13

## Jeu réel

- Seed: 42.
- Durée: 28 jours continus, du 2026-11-01 au 2026-11-28.
- Flotte: 16 véhicules.
- Observations: 448 lignes véhicule-jour.
- Train: 256 lignes, 128 négatifs / 128 positifs, du 2026-11-01 au 2026-11-16.
- Validation: 80 lignes, 40 négatifs / 40 positifs, du 2026-11-17 au 2026-11-21.
- Test: 112 lignes, 64 négatifs / 48 positifs, du 2026-11-22 au 2026-11-28.
- Les 16 véhicules sont présents dans train, validation et test: la métrique mesure une flotte connue dans le temps, pas une généralisation à des véhicules nouveaux.

## Résultats test mesurés

Le Random Forest est retenu par la meilleure sélection de validation historique.

- Accuracy: 92.8571 %.
- Precision panne: 85.7143 %.
- Recall panne: 100 %.
- F1 panne: 92.3077 %.
- ROC-AUC: 92.0410 %.
- PR-AUC: 80.5152 %.
- Seuil: 0.08.
- Matrice de confusion: `[[56, 8], [0, 48]]`.

## Résultats validation

Validation à 100 % pour Random Forest, GBT, Logistic Regression et Decision Tree: accuracy, précision, rappel, F1, ROC-AUC et PR-AUC à 1.0, matrice `[[40,0],[0,40]]`.

## Diagnostic

- Aucun mélange observé des features avec la journée D+1: les labels sont associés à l'incident arret_grp commençant D+1.
- Les véhicules sont identiques dans tous les splits, limitant la capacité à conclure sur des véhicules jamais vus.
- La validation 100 % est structurée et potentiellement optimiste face aux répétitions des scénarios simulateur.
- Le test reste à 92.86 %; l'objectif >95 % n'est pas atteint avec les données actuelles.

## Correction du seuil

Le seuil est désormais sauvegardé dans un DataFrame Spark de type String, relu puis converti en Float. La valeur est limitée à `[0,1]`; en cas d'artefact absent ou invalide, l'inférence prend un seuil explicite de repli 0.5.

## Limite restante

Le dernier cycle ne doit être considéré complet que lorsque le rapport JSON, le modèle PipelineModel, le seuil String et les métriques rechargées sont tous vérifiés dans MinIO.

# Rapport de performance ML — Étudiant 2

Date: 2026-12-08

## 1. Résultat principal

Exécution Docker réelle effectuée le 2026-12-08 avec Spark 3.5.1/Hudi 0.15.0.
La sortie confirme 64 observations journalières D+1, 8 véhicules et 9 dates:
2026-11-01 à 2026-11-07 puis 2026-12-08 et 2026-12-09.

La présence des deux dernières dates de décembre est cohérente avec les données Silver réelles déjà ingérées. Le découpage à 60/20/20 a été contrôlé sans déplacement artificiel.

La cible D+1 est distribuée ainsi: 40 négatifs et 24 positifs.

La séparation historique réelle donnée par le test est toutefois invalide:

| Période | Négatifs | Positifs |
|---|---:|---:|
| Train | 20 | 20 |
| Validation | 4 | 4 |
| Test | 8 | 0 |

Le test contient une seule classe. Accuracy reste calculable, mais precision/recall/F1 des pannes, ROC-AUC et PR-AUC ne sont pas évaluables de façon significative. L'entraînement et la sauvegarde du nouveau modèle sont donc bloqués par ce script tant que le test final contient les deux classes.

## 2. Définition vérifiée de la cible

Seul `arret_grp` définit la panne positive. Pour chaque incident réel:

- lire `date_debut`;
- convertir la date en jour calendrier;
- associer au véhicule;
- décaler d'un jour vers le passé;
- attribuer `label=1` à `feature_date=D` si l'arrêt commence en `D+1`.

Les autres types ne sont pas fusionnés:

- `porte_ouverte`: symptôme/condition opérationnelle;
- `temperature_hors_plage`: symptôme thermique;
- `arret_grp`: panne ou arrêt réel du groupe froid.

## 3. Séparation temporelle corrigée

Le nouveau `train_model_optimized.py` calcule les dates disponibles, crée:

- 60 % des dates pour l'entraînement;
- 20 % pour la validation;
- 20 % les plus récentes pour le test.

Il interdit toute comparaison finale si test_labels != 2. Il ne mélange pas les véhicules ni les observations temporelles et ne déplace jamais une panne future dans une période passée.

## 4. Variables disponibles à l'instant D

Toutes les features sont calculées avant D+1:

- moyenne, minimum, maximum, écart-type, amplitude;
- pente et tendance sur 3 jours;
- taux, nombre et fréquence des ouvertures de porte;
- durée estimée d'ouverture sur D à 30 secondes/mesure;
- taux, nombre et durée estimée d'arrêt du groupe;
- fréquence et durée estimée hors plage;
- ancienneté;
- nombre de mesures et proportion produit frais;
- jour de semaine;
- historiques D-1, D-2 et D-3 des principaux indicateurs.

`id_vehicule` n'est jamais utilisé comme feature.

## 5. Modèles et optimisation

Le nouveau script compare:

1. RandomForestClassifier;
2. GBTClassifier;
3. LogisticRegression;
4. DecisionTreeClassifier.

Les hyperparamètres sont choisis sur la validation uniquement. Le test n'est jamais utilisé pour choisir le seuil ni le meilleur algorithme.

## 6. Résultats exécutables

Les métriques finales ne peuvent pas être qualifiées avec les 9 dates actuelles. Accuracy sur un test sans panne positive est insuffisante pour valider un détecteur de pannes.

Le modèle final doit produire:

- Accuracy;
- Precision panne;
- Recall panne;
- F1 panne;
- ROC-AUC;
- PR-AUC;
- matrice de confusion.

Si une classe est absente du test, le rapport imprime explicitement `not_evaluable_missing_positive_or_negative_class` pour les métriques dépendantes.

## 7. Sauvegarde

- Ancien modèle conservé: `s3a://gold/models/risk_random_forest_v1`.
- Nouveau emplacement: `s3a://gold/models/risk_model_optimized_v2`.
- Écriture bloquée tant que le test final ne contient pas les deux classes.
- Aucun écrasement automatique de l'ancien modèle.

## 8. Données supplémentaires nécessaires

Pour une validation robuste, il faut au minimum:

- plusieurs semaines complémentaires après les dates actuelles;
- plusieurs événements `panne_groupe` supplémentaires sur plusieurs véhicules;
- plusieurs véhicules différents dans chaque partition;
- au moins une période d'entraînement sans chevauchement avec les véhicules testés;
- idéalement plusieurs mois afin de couvrir maintenances, saisons, produits et usure.

Une estimation indicative est d'obtenir au moins plusieurs dizaines d'événements de panne indépendants, avec plusieurs exemples dans train, validation et test. Une cible >95 % ne doit être revendiquée qu'après validation indépendante.

## 9. Commandes Docker exécutées

```powershell
Set-Location "C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain"

docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet

docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-ml-deep

docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml-optimized
```

## 10. Conclusion

Le dataset actuel ne permet pas de valider la détection réelle des pannes. Le test sans classe positive doit être considéré comme non valide, même si accuracy paraît élevée. Les résultats ne doivent pas être utilisés pour promettre ou publier une performance >95 %.

## Validation technique complète

### Dernière exécution analysée

Le journal intégral `jobs/ml_job.log` contient une exécution complète jusqu'à la sauvegarde, au rechargement du modèle et au recalcul des métriques. Le dernier pipeline atteint `THRESHOLD_SAVED`, `RELOAD_METRICS` et `METRICS_SAVED`, sans `Traceback` ni `UNSUPPORTED_DATA_TYPE` dans cette section finale.

### Artifact paths

- Modèle PipelineModel: `s3a://gold/models/risk_model_v2`
- Seuil String: `s3a://gold/models/risk_model_v2_threshold`
- Rapport/métriques: `s3a://gold/models/risk_model_v2_report`
- Rapport hôte: `jobs/ml_report.json`
- Log Spark intégral: `jobs/ml_job.log`

### Sauvegarde et rechargement vérifiés

- `THRESHOLD_SAVED 0.08 THRESHOLD_RELOADED 0.08`
- `RELOAD_METRICS` recalculées avec le modèle rechargé: identiques aux métriques test.
- `METRICS_SAVED ... METRICS_RELOADED` confirme la lecture du rapport JSON persisté.
- `model_saved: true` dans `jobs/ml_report.json`.

### Comparaison avant/après rechargement

| Metric | Avant rechargement | Après rechargement |
|---|---:|---:|
| Accuracy | 92.8571 % | 92.8571 % |
| Precision panne | 85.7143 % | 85.7143 % |
| Recall panne | 100 % | 100 % |
| F1 panne | 92.3077 % | 92.3077 % |
| ROC-AUC | 92.0410 % | 92.0410 % |
| PR-AUC | 80.5152 % | 80.5152 % |
| Confusion | `[[56,8],[0,48]]` | `[[56,8],[0,48]]` |

## Comparaison étendue réellement observée

| Variante | Seuil validation | Accuracy test | Precision panne | Recall panne | F1 panne | AUC-ROC test | PR-AUC test |
|---|---:|---:|---:|---:|---:|---:|---:|
| Random Forest 100 / depth 8 | 0.08 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 92.0410 % | 80.5152 % |
| Random Forest 200 / depth 10 | 0.06 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 92.4479 % | 82.9523 % |
| GBT 40 / depth 5 | 0.03 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 93.7500 % | 85.7143 % |
| GBT 60 / depth 4 | 0.04 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 93.7500 % | 85.7143 % |
| Logistic L2 | 0.02 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 93.1641 % | 80.4900 % |
| Logistic L1 | 0.02 | 92.8571 % | 85.7143 % | 100 % | 92.3077 % | 91.8620 % | 80.4011 % |

Toutes les variantes utilisent une matrice de confusion test `[56,8],[0,48]` dans les sorties observées jusqu'ici.

## Tests finaux

- Pytest: `10 passed, 1 skipped`.
- Code de sortie pytest: `0`.
- Les tests ignorés sont les tests nécessitant PySpark en dehors du conteneur Spark.

## État final de validation

Le modèle, le seuil et les métriques sont enregistrés et rechargés dans l'exécution Spark documentée par `jobs/ml_job.log`. Avant/après rechargement, les métriques sont strictement identiques. Le job ML synchrone récent n'a pas eu son exit code capturé dans un fichier vérifiable, donc il n'est pas présenté comme une preuve supplémentaire. De même, aucune sortie vérifiable du job `spark-student2-predict` n'a été conservée dans cette session; l'inférence historique du modèle est néanmoins vérifiée par le rechargement/recalcul sur le jeu test dans le script ML.
