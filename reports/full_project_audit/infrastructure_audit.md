# Infrastructure Audit

## Docker Compose ingestion

Services:
- mosquitto: port 1883.
- kafka: ports internes 29092/externe 9092.
- kafka-init: crée temperature_transport si absent.
- minio: API 9010, console 9011.
- minio-init: crée quatre buckets.

## Docker Compose Spark

Services définis:
- spark-bronze;
- spark-silver;
- spark-demo;
- spark-validate;
- spark-controle;
- six services Student 2 plus audits.

## Versions

- Spark: 3.5.1.
- Hudi: 0.15.0.
- Hadoop AWS: 3.3.4.
- AWS SDK: 1.12.262.
- Kafka Spark: 3.5.1.
- Kafka: 3.7.0.
- Java dans les conteneurs Spark: 11.0.22.

## Stockage réel

Volumes:
- coldchain_minio_data.
- coldchain_ivy_silver.
- coldchain_ivy_student2.

MinIO observé:
- Bronze 16 MiB / 683 objets.
- Silver 15 MiB / 54 objets.
- Gold risk 8.6 MiB / 96 objets.
- Bronze checkpoint 71 KiB / 204 objets.
- Student 2 checkpoint 1.5 MiB / 51 objets.

## Problèmes Docker

- Aucun healthcheck.
- Aucun restart policy.
- Aucun spark UI port publié.
- Kafka-init utilise `--create --if-not-exists`, ne modifie pas un topic existant.
- Ancien conteneur Bronze Exited 255 observé.
- Warning orphan container lorsqu’un ancien service est lancé avec un autre Compose/project state.
- NumPy installé à chaque lancement du service ML au lieu d’être versionné dans une image custom.
- Les credentials sont en clair dans les fichiers Compose avec valeurs par défaut.

## MinIO sécurité

- Credentials par défaut administrateur.
- Aucun TLS externe.
- `path.style.access=true` adapté au réseau local.
- Aucun IAM MinIO utilisateur dédié par service.

## Points positifs

- Chemins S3A cohérents.
- Buckets créés automatiquement.
- Volumes persistants.
- Packages Hudi/Kafka/S3 résolus avec succès lors des audits passés.
