# Changelog des corrections — ColdChain

## Résultat réel des validations
- Pytest : `7 passed, 1 skipped` avec `python -m pytest -q jobs/student_2/tests` (mode DEMO=1).
- Docker Compose syntax: `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet` réussi.
- Infrastructure Docker: **non exécutée** — le daemon Docker Desktop Linux n'était pas accessible (`npipe:////./pipe/dockerDesktopLinuxEngine`, fichier introuvable).
- Pipeline Bronze/Silver/Gold/ML: **non exécuté** pour la même raison.
- Jeu 28 jours généré: 1 316 119 messages, 16 véhicules, du 2026-11-01T00:00:00Z au 2026-11-28T23:59:30Z, 40 événements vérité dont 20 débuts.
- Seed exacte: 42. Commande: `python simulator/simulator.py --seed 42 --vehicules 16 --no-sleep --duration-h 672 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl`.

## Corrections
1. Docker ingestion: nom Compose `coldchain`, ports 127.0.0.1, healthchecks Kafka/Mosquitto/MinIO, restart policies, dépendances des initialiseurs.
2. Docker Spark: dépendances de santé et de complétion ajoutées sur les services principaux, predict ajouté, modèle ML unifié.
3. Bronze: retry Kafka avec compte d'essais et message explicite.
4. Silver: table absente distinguée des vraies erreurs Hudi; chargement complet uniquement au premier chargement.
5. ML: modèle officiel `risk_model_v2`, ancien `risk_random_forest_v1` intact, scripts obsolètes déplacés dans `jobs/student_2/ml/legacy/`.
6. Prédiction: sortie limitée aux six colonnes contractuelles avec modèle `risk_model_v2`.
7. Durées: pas d'échantillonnage configurable `SAMPLING_SECONDS`, intervalles réels entre timestamps avec plafonnement des trous.
8. Lags: calculés seulement pour les jours réellement consécutifs, valeur null puis remplissage explicite à 0.
9. Garde-fous: chaque split chronologique doit contenir au moins 2 positifs et 2 négatifs.
10. Erreurs silencieuses: State, KPI et incidents distinguent absent/premier chargement et vraies erreurs avec trace puis relance.
11. Configuration: `jobs/common/config.py` et `spark_session.py` ajoutés.
12. Tests: pytest, tests purs incidents/durées/splits, cas fermeture/réouverture/doublon, test Spark marqué optionnel.
13. Livraison: Makefile, `.gitignore`, `.env.example`, handoff, README mis à jour.
14. Nettoyage: `.venv` supprimé, caches __pycache supprimés, logs déplacés/supprimés depuis la racine.

## Fichiers principaux touchés
- Compose: `docker-compose.ingestion.yml`, `docker-compose.spark.yml`
- Ingestion: `jobs/bronze_ingest.py`, `jobs/silver_ingest.py`
- Streaming/Gold: `jobs/student_2/streaming/*.py`, `jobs/student_2/gold/*.py`
- ML: `jobs/student_2/ml/*.py`, `jobs/student_2/ml/legacy/*`
- Configuration: `jobs/common/*.py`, `.env.example`
- Validation: `jobs/student_2/tests/*`, `pytest.ini`, `Makefile`
- Documentation: `README.md`, `HANDOFF_ETUDIANT_3.md`

## Commandes lancées réellement
- `docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet` (réussi).
- `python -m pytest -q jobs/student_2/tests` (réussi : 7 tests passés, 1 ignoré hors Spark).
- `python simulator/simulator.py --seed 42 --vehicules 16 --no-sleep --duration-h 672 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl` (réussi).
- Lecture JSON réelle des fichiers générés pour comptage (réussie).
- `docker compose -f docker-compose.ingestion.yml up -d --wait` lors de cette finalisation (échoué, Docker Desktop/Linux daemon indisponible).

## Écarts connus
- Les dépendances Spark étaient initialement simples; elles sont maintenant factorisées avec des ancres YAML et des conditions explicites, mais n'ont pas pu être testées au démarrage faute de Docker.
- Le pipeline Bronze/Silver/Gold/ML, les comptages Hudi Gold et les métriques ML restent non exécutés.

## Validation finale exécutée le 2026-12-13
- Docker Compose: infrastructure démarrée; Kafka healthy, MinIO healthy, Mosquitto remonté sur 127.0.0.1:11883 après correction du port Windows.
- Remise à zéro autorisée: Kafka recréé et MinIO Bronze/Silver/Gold/checkpoints supprimés.
- Jeu 28 jours: 1 316 119 messages envoyés dans Kafka avec seed 42.
- Bronze réel: 2 632 238 lignes, 1 342 002 doublons supprimés, 6 581 valeurs aberrantes supprimées.
- Silver réel: 1 283 655 lignes écrites et total Hudi 1 283 655.
- Gold KPI réel: 448 lignes.
- Gold incidents: exécution lancée, comptage final non disponible dans la sortie capturée.
- ML validation: GBT observé à 1.0 avec seuil 0.03 et matrice [[40,0],[0,40]] sur validation; métriques test, baseline et prédiction: non disponibles; aucune valeur estimée.
- Tests: 9 réussis, 1 ignoré Spark hors conteneur.
