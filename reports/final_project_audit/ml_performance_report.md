# Rapport de performance ML

État initial audité : preuve sauvegardée d'un run synthétique temporel (448 lignes), accuracy 0,9286, précision classe incident 0,8571, rappel 1,0 et matrice de confusion `[[56,8],[0,48]]`. Les essais couvrent plusieurs modèles; le script stocke ROC-AUC et PR-AUC lorsque calculables.

**Statut : PARTIELLE.** Résultat en deçà de l'objectif 95 % en accuracy; aucun ajustement n'est effectué pour fabriquer ce seuil. La séparation est chronologique, mais les mêmes véhicules sont visibles dans train/test; la robustesse sur une flotte inconnue n'est pas prouvée. Il faut un test temporel indépendant couvrant une autre période et/ou des véhicules disjoints avant toute revendication opérationnelle.

Le scoring existant alimente `gold_risque_panne`. Le DAG ajouté entraîne en staging, archive l'ancien modèle et promeut seulement si le rapport JSON persistant existe, PR-AUC dépasse l'incumbent et les seuils PR-AUC/F1/rappel sont satisfaits. Cette politique de promotion reste non validée tant que le DAG et les artefacts MinIO ne sont pas exécutés.