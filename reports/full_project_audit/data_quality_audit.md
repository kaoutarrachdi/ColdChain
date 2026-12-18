# Data Quality Audit — Bronze, Silver, Gold

## Bronze

Chemin: `s3a://bronze/temperature/`, partitionné par `date`.

Preuves:
- 16 MiB observés, 683 objets.
- Jobs: `jobs/bronze_ingest.py`.
- Format Parquet.
- Les messages illisibles sont conservés avec la partition `date=invalide`.
- Dépendance réelle à Kafka `temperature_transport`.

Points faibles:
- Conteneur Bronze récent observé Exited 255: l’audit n’a pas confirmé son cycle complet à chaque redémarrage.
- Une ancienne URL Kafka non résoluble apparaît dans les logs: l’ancienne instance avait échoué avant la reprise après modification infrastructure.
- Aucun healthcheck ne détecte une panne Spark Streaming avant le redémarrage manuel.
- Bronze conserve les valeurs aberrantes volontairement; cela est conforme à sa responsabilité mais nécessite que Silver les filtre.

## Silver

Chemin: `s3a://silver/silver_mesures/`, Hudi COW.

Preuves:
- Schéma 160462 lignes lors du dernier audit complet.
- Clé composite `id_vehicule,ts` distincte sans doublon.
- 15 MiB, 54 objets observés dans l’état actuel.
- Filtrage des températures entre -40 et 60.
- Déduplication par `msg_id`.
- Limites frais/surgelé.
- Champ `hors_plage` calculé depuis `t_min/t_max`.

Risques:
- `silver_ingest.py` cherche `ingest_ts` pour le mode incrémental; les données préexistantes avec aucun Hudi ou nouveau chemin peuvent forcer un chargement complet.
- Le Bronze peut contenir des timestamps hors de la plage Silver, mais aucun contrôle approfondi des timestamps invalides n’est décrit dans ce rapport.
- Le nettoyage utilise une borne de valeurs ±fixe, pas un contrôle dynamique d’unité/producteur.

## Gold incidents

Chemin: `s3a://gold/gold_incidents_trajet/`.

Preuves:
- 113 lignes distinctes lors du dernier audit.
- Clé `incident_id` sans doublon.
- Partition `date`.
- Types portes, température et arrêt GRP observés.

Limites:
- `gold_incidents_trajet.py` ne reconstruit pas les incidents à partir de Silver; le script principal repose sur l’échantillon Streaming.
- Les incidents ouverts peuvent être écrits plusieurs fois avec le même identifiant stable lors de l’évolution du statut, ce qui est compatible avec un upsert si `updated_ts` précombine correctement.

## Gold KPI

Chemin: `s3a://gold/gold_kpi_quotidien/`.

Preuves:
- 56 lignes distinctes dans l’audit historique = 7 jours × 8 véhicules.
- Clé `date,id_vehicule`.
- KPI comporte conformité, température, portes, dépassements et arrêt GRP.

Limite:
- Les durées sont estimées avec un pas de 30 secondes dans le KPI; en cas de données irrégulières, une durée calculée sur les timestamps est plus fiable.
- Absence de contrôle de cohérence KPI/Silver visible lors de chaque exécution.

## Gold risque

Chemin: `s3a://gold/gold_risque_panne/`.

Preuves:
- 24 lignes lors des audits précédents.
- Persistance 8.6 MiB, 96 objets observée.
- Clé `id_vehicule,date_prediction` sans doublon dans l’audit précédent.

Limite:
- Les partitions incluaient des dates 2026-12-08/12-09 et 2026-11-06/07 dans les objets observés.
- Les données couvrent un très petit nombre de dates et véhicules.
