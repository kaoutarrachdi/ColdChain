# Procédures de validation

## Tests locaux sans Docker

```powershell
$env:DEMO = "1"
python -m pytest -q jobs/student_2/tests
python -m compileall -q bridge jobs simulator airflow/dags
```

## Compose et intégration

Sur une machine avec Docker Desktop : `docker compose config --quiet`, construire les images, puis démarrer avec `docker compose up -d --wait`. Vérifier `docker compose ps -a`, healthchecks, logs et tâches Airflow. Exécuter un petit flux, vérifier les offsets Kafka, objets Bronze/date, clés Hudi, déduplication et tables Gold; exécuter le publisher puis vérifier les quatre tables PostgreSQL et ouvrir le dashboard.

Le scénario historique reproductible du README permet de tester le rejeu, qualité, Silver et faits Gold. Pour le backfill Airflow, sélectionner uniquement une période présente sous `bronze/temperature/date=...`. Simuler doublons, températures aberrantes et messages tardifs avec le simulateur déjà configuré; vérifier aussi reprise après redémarrage sans effacer le checkpoint.

## Preuves

Conserver code de sortie, logs et comptes de lignes de chaque run. Une configuration Compose valide n'est pas un test de runtime; des tests unitaires ne sont pas un test E2E; un fichier dashboard ne prouve pas qu'il a été chargé. Les résultats effectivement disponibles sont consignés dans `reports/final_project_audit/test_results.md` et `integration_report.md`.