# Guide complet de tests manuels — Projet COLDCHAIN — Étudiant 2

Ce guide décrit uniquement les tests manuels fondés sur les fichiers réels du projet. Les commandes suivantes ne sont pas exécutées automatiquement par ce guide.

## Précautions

- Ouvre **Docker Desktop** avant les tests.
- Dans PowerShell, place-toi à la racine du projet :

```powershell
Set-Location "C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain"
```

- Ne supprime pas les buckets MinIO.
- Ne supprime pas les checkpoints.
- Ne supprime pas les tables Hudi.
- Ne vide pas le topic Kafka.
- Ne lance pas plusieurs instances du même Streaming avec le même checkpoint.
- Le rejeu de `historique.jsonl` contient 164585 messages : ne l'utilise pas comme un simple test, sauf pour préparer volontairement les données historiques.
- Toutes les commandes `run --rm` sont isolées : elles utilisent l'environnement Docker du projet sans lancer l'application comme service permanent.
- Les tests écriture sont explicitement marqués **ÉCRITURE**.

## Variables connues

- Topic Kafka : `temperature_transport`
- Broker interne : `kafka:29092`
- Broker depuis Windows : `localhost:9092`
- Mosquitto : `localhost:1883`
- MinIO API : `localhost:9010`
- MinIO Console : `http://localhost:9011`
- Utilisateurs MinIO par défaut : `minioadmin` / `minioadmin123`
- Bronze : `s3a://bronze/temperature/`
- Silver : `s3a://silver/silver_mesures/`
- Gold incidents : `s3a://gold/gold_incidents_trajet/`
- Gold KPI : `s3a://gold/gold_kpi_quotidien/`
- Gold risques : `s3a://gold/gold_risque_panne/`
- États Streaming : `s3a://gold/incident_state/`
- Modèle : `s3a://gold/models/risk_random_forest_v1`
- Checkpoint Streaming : `s3a://checkpoints/student2_incidents/`

---

# TEST 1 — Vérification de l'environnement

## 1.1 Vérifier PowerShell et le dossier du projet

**Nom du test** : Emplacement du projet

Objectif : confirmer que les commandes sont lancées depuis la racine du projet.

Commande PowerShell :

```powershell
Set-Location "C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain"
Get-Location
Get-ChildItem
```

Résultat attendu :

- Le chemin affiché doit être `C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain`.
- Les dossiers `bridge`, `jobs`, `mosquitto`, `simulator` et les fichiers Docker Compose doivent être visibles.

Interprétation :

- PASS : le chemin et les fichiers principaux sont présents.
- FAIL : réouvre le dossier `coldchain` dans VS Code ou corrige le chemin.
- WARNING : un dossier déplacé peut rendre les volumes Docker relatifs invalides.

## 1.2 Vérifier Python

**Nom du test** : Python hôte

Objectif : connaître l'interpréteur Python disponible pour les ponts locaux.

Commande PowerShell :

```powershell
python --version
python -m pip --version
```

Résultat attendu :

- Une version Python doit être affichée.
- Le venv historique peut être cassé s'il pointe vers un ancien chemin `C:\Python311\python.exe`. Utilise de préférence l'interpréteur actif par `python`, sans modifier le projet.

Interprétation :

- PASS : Python et pip répondent.
- FAIL : installe ou sélectionne une version compatible avec les paquets `paho-mqtt` et `confluent-kafka`.
- WARNING : pour Docker, Spark est autonome et n'utilise pas nécessairement cette version Python hôte.

Correction possible :

```powershell
python -m pip install -r requirements.txt
python -c "import paho.mqtt.client, confluent_kafka; print('Dépendances bridge: OK')"
```

Cette commande installe les dépendances locales décrites dans `requirements.txt` et ne lance aucun test métier.

## 1.3 Vérifier Java

**Nom du test** : Java hôte

Objectif : vérifier Java pour les outils locaux et la lecture des versions Spark.

Commande PowerShell :

```powershell
java -version
```

Résultat attendu :

- Java doit répondre.
- L'exécution Docker confirme Spark avec Java 11 dans l'image officielle, indépendamment de Java hôte.

Interprétation :

- PASS : Java hôte accessible.
- FAIL : installe ou ajoute Java au `PATH`.
- WARNING : le conteneur Spark utilise sa propre JVM.

## 1.4 Vérifier Docker

**Nom du test** : Docker Engine et Docker Desktop

Objectif : vérifier Docker avant tout lancement Compose.

Commande PowerShell :

```powershell
docker --version
docker info
```

Résultat attendu :

- Docker répond avec une version.
- Docker Desktop expose un moteur actif.
- `docker info` affiche Server, containers et images.

Interprétation :

- PASS : Docker Engine est actif.
- FAIL : démarre Docker Desktop puis relance `docker info`.
- WARNING : une instance Docker distante peut être utilisée si le contexte Docker est incorrect.

## 1.5 Vérifier Docker Compose

**Nom du test** : Docker Compose

Objectif : vérifier Compose V2.

Commande PowerShell :

```powershell
docker compose version
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config --quiet
```

Résultat attendu :

- Compose doit afficher une version.
- `config --quiet` ne doit produire aucune erreur de syntaxe.

Interprétation :

- PASS : les deux fichiers Compose sont compatibles.
- FAIL : vérifier l'ordre des fichiers et les variables `${...:-...}`.
- WARNING : aucune sortie n'est normale pour `config --quiet`.

## 1.6 Vérifier les conteneurs

**Nom du test** : Conteneurs actifs

Objectif : confirmer les services déjà démarrés.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml ps -a
```

Résultat attendu :

- `coldchain-kafka-1` : Up.
- `coldchain-mosquitto-1` : Up.
- `coldchain-minio-1` : Up.
- `kafka-init` et `minio-init` : Exited (0).

Interprétation :

- PASS : les quatre services principaux sont visibles et les initialisateurs ont réussi.
- FAIL : démarre l'infrastructure avec `docker compose -f docker-compose.ingestion.yml up -d`.
- WARNING : un initialisateur Exited (1) indique une initialisation en échec.

## 1.7 Vérifier les réseaux Docker

**Nom du test** : Réseau Compose

Objectif : vérifier que les conteneurs peuvent communiquer sur le réseau créé par Compose.

Commande PowerShell :

```powershell
docker network ls
docker network inspect coldchain_default
```

Résultat attendu :

- Un réseau nommé `coldchain_default` doit exister.
- Les conteneurs Kafka, MinIO et Mosquitto doivent être présents dans ses endpoints.

Interprétation :

- PASS : tous les conteneurs attendus sont attachés au réseau.
- FAIL : relance l'infrastructure avec `docker compose -f docker-compose.ingestion.yml up -d`.
- WARNING : le nom du réseau peut varier si le dossier est ouvert sous un autre nom ou si Docker Compose utilise un projet distinct.

## 1.8 Vérifier les volumes Docker

**Nom du test** : Persistance Docker

Objectif : vérifier les volumes MinIO et Ivy utilisés par le projet.

Commande PowerShell :

```powershell
docker volume ls
docker volume inspect coldchain_minio_data
docker volume ls --filter name=ivy
```

Résultat attendu :

- `coldchain_minio_data` doit exister.
- `ivy_silver` et/ou `ivy_student2` peuvent être créés après le premier job Spark.

Interprétation :

- PASS : les volumes sont visibles.
- FAIL : démarre les services concernés.
- WARNING : ne supprime aucun volume pendant les tests.

## 1.9 Vérifier les images utilisées

**Nom du test** : Images Spark, Kafka, MinIO et Mosquitto

Objectif : confirmer les versions exactes définies dans les fichiers Compose.

Commande PowerShell :

```powershell
docker image ls | Select-String "apache/spark|apache/kafka|scnd/minio-mirror|scnd/mc-mirror|eclipse-mosquitto"
```

Résultat attendu :

- Spark `3.5.1`.
- Kafka `3.7.0`.
- Miroir MinIO `scnd/minio-mirror`.
- Miroir mc `scnd/mc-mirror`.
- Eclipse Mosquitto.

Interprétation :

- PASS : les images présentes correspondent aux fichiers Compose.
- FAIL : l'image peut être téléchargée au lancement, mais vérifie que Docker Desktop a accès à Internet.
- WARNING : ne remplace pas volontairement les versions sans compatibilité Hudi testée.

---

# TEST 2 — Vérification de l'infrastructure

## 2.1 Démarrer l'infrastructure

**Nom du test** : Démarrage contrôlé

Objectif : démarrer uniquement les composants réels d'ingestion.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml up -d
Start-Sleep -Seconds 5
docker compose -f docker-compose.ingestion.yml ps
```

Résultat attendu :

- Kafka, Mosquitto et MinIO apparaissent Up.
- Kafka-init et MinIO-init apparaissent Exited (0).

Interprétation :

- PASS : tous les services sont actifs.
- FAIL : vérifier Docker Desktop, les ports `1883`, `9092`, `9010`, `9011` et les logs.
- WARNING : utilise `docker compose ... logs <service>` pour diagnostic seulement.

## 2.2 Vérifier les logs Kafka

**Nom du test** : Santé Kafka

Objectif : détecter les erreurs de démarrage Kafka.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml logs --tail=100 kafka
```

Résultat attendu :

- Le broker doit signaler son démarrage.
- Aucun `UnknownHostException` permanent ne doit apparaître.

Interprétation :

- PASS : Kafka est démarré sans exception bloquante.
- FAIL : redémarre Docker Desktop puis relance Compose.
- WARNING : les messages de contrôleur temporaires peuvent disparaître après stabilisation.

## 2.3 Vérifier Mosquitto

**Nom du test** : Santé MQTT

Objectif : vérifier que Mosquitto écoute sur le port `1883`.

Commande PowerShell :

```powershell
Test-NetConnection localhost -Port 1883
docker compose -f docker-compose.ingestion.yml logs --tail=50 mosquitto
```

Résultat attendu :

- `TcpTestSucceeded : True`.
- Aucun refus de connexion dans les logs.

Interprétation :

- PASS : Mosquitto est accessible depuis Windows.
- FAIL : vérifie qu'un autre processus n'utilise pas le port `1883`.
- WARNING : `allow_anonymous true` est la configuration réelle de test.

## 2.4 Vérifier MinIO

**Nom du test** : Santé MinIO

Objectif : vérifier l'API et la console MinIO.

Commande PowerShell :

```powershell
Test-NetConnection localhost -Port 9010
Test-NetConnection localhost -Port 9011
Start-Process "http://localhost:9011"
```

Résultat attendu :

- Les deux ports répondent.
- La console MinIO s'ouvre.
- Les identifiants sont `minioadmin` / `minioadmin123` sauf `.env` modifié.

Interprétation :

- PASS : API et console accessibles.
- FAIL : vérifie le conteneur `minio` et les ports `9010/9011`.
- WARNING : ne modifie pas les buckets depuis la console pendant un test Spark actif.

## 2.5 Vérifier les buckets

**Nom du test** : Buckets MinIO réels

Objectif : vérifier la création des buckets.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 ${MINIO_ROOT_USER:-minioadmin} ${MINIO_ROOT_PASSWORD:-minioadmin123}; mc ls local"
```

Résultat attendu :

```text
bronze/
silver/
gold/
checkpoints/
```

Interprétation :

- PASS : les quatre buckets sont visibles.
- FAIL : vérifie le service `minio-init` et ses identifiants.
- WARNING : si les buckets sont vides, les jobs de données ne sont pas encore exécutés.

## 2.6 Vérifier la communication Docker vers Kafka

**Nom du test** : Résolution réseau Kafka

Objectif : confirmer que les conteneurs utilisent `kafka:29092`.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka getent hosts kafka
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092
```

Résultat attendu :

- Une adresse interne doit être retournée.
- Les versions de l'API Kafka doivent être affichées.

Interprétation :

- PASS : Kafka répond sur `kafka:29092`.
- FAIL : vérifie le réseau Compose et redémarre Kafka.
- WARNING : `localhost:9092` est réservé aux outils Windows, pas aux conteneurs.

## 2.7 Vérifier Spark

**Nom du test** : Chargement du service Spark

Objectif : confirmer que le conteneur Spark, Hudi, Hadoop AWS et MinIO peuvent démarrer.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-incidents
```

Cette commande est une **LECTURE** principalement, mais elle peut ouvrir une Spark session Hudi. Elle ne doit pas créer de nouvelle version si la table existe déjà.

Résultat attendu :

- Image `apache/spark:3.5.1` démarrée.
- Résolution de `hudi-spark3.5-bundle_2.12:0.15.0`.
- Résolution de `hadoop-aws:3.3.4`.
- Affichage du nombre de lignes ou des types incidents.

Interprétation :

- PASS : Spark peut lire les dépendances Gold.
- FAIL : vérifie les logs, la connexion MinIO et les packages résolus.
- WARNING : le premier lancement peut attendre le téléchargement Maven/Ivy.

---

# TEST 3 — Vérification de Kafka

## 3.1 Lister les topics

**Nom du test** : Topics Kafka

Objectif : vérifier les topics disponibles.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Résultat attendu :

- `temperature_transport` doit être affiché.

Interprétation :

- PASS : le topic existe.
- FAIL : vérifie `kafka-init` ou démarre Kafka.
- WARNING : d'autres topics internes peuvent apparaître selon Kafka.

## 3.2 Décrire le topic

**Nom du test** : Partitions et réplication

Objectif : vérifier la configuration réelle du topic.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic temperature_transport
```

Résultat attendu :

- 3 partitions.
- Factor de réplication `1`.
- Leader disponible pour chaque partition.

Interprétation :

- PASS : configuration conforme au fichier Compose.
- FAIL : ne recrée pas le topic. Diagnostique d'abord Kafka.
- WARNING : aucun Leader signifie un broker ou une configuration à revoir.

## 3.3 Consommer les premiers messages

**Nom du test** : Lecture du topic

Objectif : vérifier que Kafka contient des messages lisibles.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic temperature_transport --from-beginning --property print.key=true --property key.separator='|' --max-messages 10
```

Résultat attendu :

- Dix lignes au maximum.
- Format clé JSON : `<id_vehicule>|<JSON>`.
- Exemple : `V001|{"msg_id":"...","id_vehicule":"V001",...}`.

Interprétation :

- PASS : messages JSON présents avec clés cohérentes.
- FAIL : aucun message peut être normal si aucun rejeu/simulateur n'a produit de données.
- WARNING : `temperature` peut être hors plage même dans les données normales si du bruit est simulé.

## 3.4 Vérifier le format JSON

**Nom du test** : Champs du contrat

Objectif : reconnaître un message conforme au contrat JSON existant.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic temperature_transport --max-messages 1
```

Résultat attendu :

- `msg_id` : chaîne unique.
- `id_vehicule` : chaîne.
- `ts` : chaîne ISO UTC contenant `Z`.
- `temperature` : nombre.
- `porte_ouverte` : booléen.
- `groupe_froid_actif` : booléen.
- `lat` / `lon` : nombres.
- `type_produit` : `frais` ou `surgele`.
- `anciennete_jours` : entier.

Interprétation :

- PASS : tous les champs attendus sont présents.
- FAIL : une valeur manquante ou mal typée sera rejetée par la validation Silver/Streaming.
- WARNING : Bronze conserve les messages bruts avant nettoyage.

## 3.5 Vérifier les offsets

**Nom du test** : Avancement du topic

Objectif : vérifier que les offsets suivent les publications.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
```

Résultat attendu :

- Une liste peut être vide si aucun consommateur Kafka n'a encore enregistré de groupe.
- Le Streaming avec checkpoint interne peut ne pas apparaître comme un groupe standard si les offsets sont gérés par Spark.

Interprétation :

- PASS : le groupe peut être vide avant un premier consommateur.
- FAIL : l'absence d'un groupe après démarrage Streaming prolongé reste anormale si Kafka est accessible.
- WARNING : n'utilise pas cette commande comme preuve unique de consommation.

## 3.6 Publication Kafka isolée — ÉCRITURE

**Nom du test** : Message de test isolé

Objectif : vérifier la réception live avec un identifiant clairement réservé au test.

Précaution : cette commande ajoute un message au topic. Elle peut déclencher un micro-batch Streaming et écrire un état Hudi pour `V999`. Ne publie pas ce message si aucun Streaming n'est lancé volontairement.

Commande PowerShell :

```powershell
$testMessage = '{"msg_id":"AUDIT-V999-20261208-1","id_vehicule":"V999","ts":"2026-12-08T12:00:00Z","temperature":99.0,"porte_ouverte":true,"groupe_froid_actif":false,"lat":39.9,"lon":116.3,"type_produit":"frais","anciennete_jours":900}'
$testMessage | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
```

La commande ci-dessus n'inclut pas la clé Kafka explicitement. Pour publier avec `V999` comme clé :

```powershell
$testLine = 'V999|' + '{"msg_id":"AUDIT-V999-20261208-1","id_vehicule":"V999","ts":"2026-12-08T12:00:00Z","temperature":99.0,"porte_ouverte":true,"groupe_froid_actif":false,"lat":39.9,"lon":116.3,"type_produit":"frais","anciennete_jours":900}'
$testLine | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
```

Résultat attendu :

- Aucun refus du producteur.
- Après consommation, la clé est `V999` et le JSON est lisible.

Interprétation :

- PASS : le message apparaît avec `AUDIT-V999-20261208-1`.
- FAIL : Kafka est inaccessible ou le topic n'existe pas.
- WARNING : `temperature=99` déclenche une mesure hors plage; elle ne devient un incident fermé/ouvert qu'après le seuil configuré et un retour à la normale.

Ne rejoue pas ce message plusieurs fois avec `msg_id` différent si tu veux tester uniquement la déduplication.

---

# TEST 4 — Vérification des données Silver

## Prérequis

- Le bucket Silver doit contenir `silver_mesures`.
- Les données historiques doivent avoir été produites par les jobs Étudiant 1.

## 4.1 Contrôle qualité complet

**Nom du test** : Audit Silver

Objectif : vérifier la cohérence entre Bronze et Silver.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-controle
```

Résultat attendu :

- Nombre Bronze, doublons supprimés, aberrantes supprimées.
- Nombre Silver.
- PASS pour clés uniques.
- PASS pour aucun doublon `msg_id`.
- PASS pour aucune température aberrante hors `[-40,60]`.
- PASS pour limites `t_min/t_max` cohérentes.
- PASS pour le résumé par véhicule.

Interprétation :

- PASS : tous les PASS attendus apparaissent.
- FAIL : compare les comptes Bronze/Silver et vérifie que `spark-silver` a été exécuté.
- WARNING : Bronze et Silver peuvent être en attente si aucun Silver incrémental n'a été lancé après Bronze.

## 4.2 Audit Hudi des clés Silver

**Nom du test** : Schéma, clés et doublons Silver

Objectif : utiliser l'audit Hudi créé pour l'auditeur Étudiant 2.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-hudi
```

Résultat attendu :

- `TABLE silver_mesures`.
- `ROWS` doit être positif.
- `DISTINCT_BUSINESS_KEYS` doit égaler `ROWS` pour les clés `[id_vehicule, ts]`.
- `DUPLICATE_BUSINESS_KEYS: 0`.
- `PARTITIONS` doit afficher les dates disponibles.

Interprétation :

- PASS : aucune clé métier dupliquée.
- FAIL : vérifie `silver_ingest.py` et son upsert Hudi.
- WARNING : les partitions peuvent être moins nombreuses si aucun historique complet n'a été chargé.

## 4.3 Inspecter Silver via MinIO

**Nom du test** : Persistance Silver physique

Objectif : vérifier les objets Hudi dans le bucket.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/silver/silver_mesures"
```

Résultat attendu :

- Taille supérieure à zéro.
- Nombre d'objets supérieur à zéro.
- Chemin `silver/silver_mesures` visible.

Interprétation :

- PASS : la table existe physiquement.
- FAIL : exécute `spark-silver` sur Bronze.
- WARNING : ne supprime pas la table pour effectuer un test.

## 4.4 Requêtes Spark SQL et PySpark disponibles

**Nom du test** : Inspection métier Silver

Objectif : fournir les requêtes exactes souhaitées.

Le projet ne fournit pas de service `spark-sql` dédié ni de script interactif Spark SQL général. Pour les requêtes ci-dessous, utilise les scripts d'audit existants ou demande au Spark driver d'un futur DAG de les exécuter. La commande suivante lance l'audit disponible immédiatement :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-hudi
```

Requêtes SQL à exécuter depuis un Spark SQL configuré avec Hudi :

```sql
-- Nombre de lignes
SELECT count(*) AS nombre_lignes FROM silver_mesures;

-- Premières lignes
SELECT * FROM silver_mesures ORDER BY ts LIMIT 20;

-- Véhicules disponibles
SELECT id_vehicule, count(*) AS nombre_mesures
FROM silver_mesures
GROUP BY id_vehicule
ORDER BY id_vehicule;

-- Timestamps min/max
SELECT min(ts) AS premier_ts, max(ts) AS dernier_ts
FROM silver_mesures;

-- Valeurs manquantes
SELECT
  sum(CASE WHEN id_vehicule IS NULL THEN 1 ELSE 0 END) AS id_null,
  sum(CASE WHEN ts IS NULL THEN 1 ELSE 0 END) AS ts_null,
  sum(CASE WHEN temperature IS NULL THEN 1 ELSE 0 END) AS temperature_null,
  sum(CASE WHEN porte_ouverte IS NULL THEN 1 ELSE 0 END) AS porte_null,
  sum(CASE WHEN groupe_froid_actif IS NULL THEN 1 ELSE 0 END) AS grp_null
FROM silver_mesures;

-- Doublons de clé métier
SELECT id_vehicule, ts, count(*) AS occurrences
FROM silver_mesures
GROUP BY id_vehicule, ts
HAVING count(*) > 1;

-- Cohérence des plages
SELECT count(*) AS incoherences
FROM silver_mesures
WHERE hors_plage != ((temperature < t_min) OR (temperature > t_max));
```

Interprétation :

- PASS : nombre positif, aucune valeur essentielle manquante, aucun doublon, aucune incoherence de plage.
- FAIL : clés dupliquées, null essentiel ou incohérence entre `hors_plage` et les limites.
- WARNING : les tables Hudi temporaires doivent être chargées avec `spark.read.format("hudi")` avant l'exécution SQL.

---

# TEST 5 — Vérification du Streaming Étudiant 2

## 5.1 Lancer le Streaming en rejeu historique contrôlé — ÉCRITURE

**Nom du test** : Streaming avec données déjà disponibles

Objectif : tester le script réel avec le rejeu disponible dans Kafka.

Commande PowerShell :

```powershell
$env:INCIDENT_AVAILABLE_NOW = "1"
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents
```

Précaution : lance une seule fois ce mode sur un checkpoint déjà initialisé. Le mode available-now doit traiter les données disponibles puis s'arrêter.

Résultat attendu :

- Le log Spark doit afficher le topic et les dépendances Kafka/Hudi.
- `micro-batch` doit apparaître avec un nombre de mesures valides.
- Le checkpoint doit être créé sous `s3a://checkpoints/student2_incidents/`.
- Les tables `gold_incidents_trajet` et `incident_state` peuvent recevoir des upserts.

Interprétation :

- PASS : plusieurs micro-batches, aucune exception bloquante et lignes Gold persistées.
- FAIL : `TopicNotFoundException`, chemin MinIO inaccessible ou dépendance Hudi manquante.
- WARNING : les données historiques en entrée peuvent avoir des timestamps anciens relativement au temps système.

## 5.2 Valider contre la vérité historique

**Nom du test** : Validation des incidents historiques

Objectif : comparer les résultats Hudi aux fichiers réels de vérité historique.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-validate-stream
```

Résultat attendu :

- `VALIDATION STREAMING ÉTUDIANT 2`.
- `Intervalles vérité vérifiés` positif.
- `Intervalles avec incident Hudi détecté` doit être proche ou égal aux intervalles vérifiés.
- Les types incidents doivent être listés.

Interprétation :

- PASS : tous les intervalles attendus sont détectés.
- FAIL : 0 détection ou un écart important.
- WARNING : la détection porte ouverte ou GRP peut dépendre des seuils configurés dans l'environnement.

## 5.3 Observer les seuils de détection

**Nom du test** : Configuration des seuils

Objectif : vérifier que les seuils sont contrôlés par les variables exactes du service.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml config | Select-String "INCIDENT_AVAILABLE_NOW|TEMP_INCIDENT_MINUTES|DOOR_INCIDENT_MINUTES|GRP_INCIDENT_MINUTES"
```

Résultat attendu :

- `INCIDENT_AVAILABLE_NOW: 1` par défaut.
- `TEMP_INCIDENT_MINUTES: 5`.
- `DOOR_INCIDENT_MINUTES: 10`.
- `GRP_INCIDENT_MINUTES: 10`.

Interprétation :

- PASS : les quatre variables sont présentes.
- FAIL : la sortie n'affiche pas les variables, vérifie Compose.
- WARNING : les seuils ont changé si les variables sont définies dans ton `.env`.

Pour modifier seulement pour un test manuel d'une seule exécution :

```powershell
$env:TEMP_INCIDENT_MINUTES = "5"
$env:DOOR_INCIDENT_MINUTES = "10"
$env:GRP_INCIDENT_MINUTES = "10"
```

Cela ne modifie pas Docker Compose, mais les variables sont reprises par Compose pour une commande suivante. Les remettre aux valeurs par défaut après test.

## 5.4 Déduplication live — ÉCRITURE

**Nom du test** : Deux messages avec le même `msg_id`

Objectif : vérifier que `dropDuplicates(["msg_id"])` réduit les doublons.

Prérequis : démarre le Streaming en continu dans un premier terminal PowerShell :

```powershell
$env:INCIDENT_AVAILABLE_NOW = "0"
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents
```

Dans un second terminal, publie exactement deux fois le même message :

```powershell
$testLine = 'V999|' + '{"msg_id":"AUDIT-DUP-20261208-1","id_vehicule":"V999","ts":"2026-12-08T12:00:00Z","temperature":99.0,"porte_ouverte":true,"groupe_froid_actif":false,"lat":39.9,"lon":116.3,"type_produit":"frais","anciennete_jours":900}'
$testLine | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
$testLine | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
```

Résultat attendu :

- Le prochain micro-batch peut afficher `1 mesures valides` pour une ligne après déduplication.
- Les deux publications Kafka peuvent être visibles séparément, mais le batch Spark ne doit pas créer deux traitements pour le même `msg_id`.

Interprétation :

- PASS : une seule mesure/état est produit pour les deux répliques.
- FAIL : plusieurs états ou incidents avec le même début sont écrits avec le même identifiant stable.
- WARNING : un seul micro-batch peut ne pas contenir les deux messages en raison du découpage Spark.

## 5.5 Watermark et événements retardés

**Nom du test** : Retard événement Kafka

Objectif : tester le comportement avec un timestamp événement ancien ou tardif.

Le code contient `.withWatermark("ts", "10 minutes")`. Il ne fournit pas de script de validation de watermark autonome.

Publie un message avec un timestamp plus ancien que le batch courant, mais valide :

```powershell
$lateLine = 'V999|' + '{"msg_id":"AUDIT-LATE-20261208-1","id_vehicule":"V999","ts":"2026-12-08T11:45:00Z","temperature":99.0,"porte_ouverte":true,"groupe_froid_actif":false,"lat":39.9,"lon":116.3,"type_produit":"frais","anciennete_jours":900}'
$lateLine | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
```

Résultat attendu :

- Le message est reçu.
- Un message plus ancien que 10 minutes peut être accepté ou exclu selon la valeur maximale d'eau déjà observée.
- Aucun crash ne doit se produire.

Interprétation :

- PASS : réception sans crash et comportement cohérent avec l'eau.
- FAIL : erreur JSON/Schema ou arrêt du query Spark.
- WARNING : ce test n'est pas parfaitement déterministe sans fenêtre glissante intégrée au query.

Limitation réelle : `sliding_windows.py` contient une fonction auxiliaire de fenêtre 10 minutes / 2 minutes, mais elle n'est pas appelée par `incident_detection.py`. Le test ne peut donc pas démontrer seul des fenêtres glissantes dans le pipeline principal actuel.

## 5.6 Suivi d'état et incidents

**Nom du test** : Dérive des états par véhicule

Objectif : observer les compteurs persistants pour `V999`.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/gold/incident_state; mc du local/gold/gold_incidents_trajet"
```

Résultat attendu :

- Objet persistant dans `gold/incident_state` après traitement d'une mesure valide.
- Objet persistant dans `gold/gold_incidents_trajet` uniquement si les seuils ont été atteints ou si les données historiques ont généré des incidents.

Interprétation :

- PASS : les deux chemins apparaissent après leurs micro-batches.
- FAIL : un chemin absent signifie que l'écriture foreachBatch n'a pas été exécutée.
- WARNING : un seul message hors plage ne suffit pas pour dépasser la durée de 5 minutes.

## 5.7 Vérifier les logs de micro-batch

**Nom du test** : Observabilité du Streaming

Objectif : confirmer les compteurs produits par le script.

Commande à lancer pendant que le Streaming est actif :

```powershell
[Console]::WriteLine("Observe les lignes : [student2] micro-batch ...")
```

Ne filtre pas les logs dans cette commande. Observe directement le terminal Streaming.

Résultats attendus :

- `[student2] micro-batch <id>: <n> mesures valides, <n> incidents/maj`.
- `aucune mesure valide` pour un batch contenant uniquement des doublons ou des données invalides.

Interprétation :

- PASS : les micro-batches sont déclenchés et les compteurs sont cohérents.
- FAIL : aucune ligne Spark Streaming et aucune source Kafka ne peut être prouvée.
- WARNING : les messages Spark WARN ne représentent pas automatiquement une erreur métier.

## 5.8 Vérifier le checkpoint dans MinIO

**Nom du test** : Checkpoint persistent

Objectif : vérifier que le checkpoint existe dans MinIO.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/checkpoints/student2_incidents; mc ls --recursive local/checkpoints/student2_incidents"
```

Résultat attendu :

- Taille supérieure à zéro.
- Dossiers commits/offsets et/ou metadata présents.

Interprétation :

- PASS : checkpoint persistant créé.
- FAIL : Spark n'a pas démarré ou S3A est mal configuré.
- WARNING : après le premier démarrage, Spark peut prendre plusieurs micro-batches avant une structure visible complète.

---

# TEST 6 — Vérification des tables Gold

## 6.1 Audit complet des trois tables

**Nom du test** : Schémas, clés, doublons et partitions

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-hudi
```

Résultat attendu :

- `TABLE gold_incidents_trajet`.
- `TABLE gold_kpi_quotidien`.
- `TABLE gold_risque_panne`.
- `ROWS` positif.
- `DISTINCT_BUSINESS_KEYS` égal à `ROWS`.
- `DUPLICATE_BUSINESS_KEYS: 0`.

Interprétation :

- PASS : les trois tables sont lisibles, sans doublon de clé métier.
- FAIL : une table absente ou un écart de clé indique un problème Hudi/Silver/MinIO.
- WARNING : `gold_kpi_quotidien` peut être vide si le job KPI n'a jamais été lancé.

## 6.2 Inspecter séparément les incidents

**Nom du test** : Gold incidents

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-incidents
```

Résultat attendu :

- Nombre stable de lignes dans `gold_incidents_trajet`.
- Résumés par type incident et par véhicule.

Interprétation :

- PASS : incidents et véhicules visibles.
- FAIL : table vide ou Spark ne peut pas lire Hudi.
- WARNING : 0 incident peut être normal avant le Streaming historique/live.

## 6.3 Inspecter les KPI

**Nom du test** : Gold KPI

Cette commande est une **ÉCRITURE Hudi** puisqu'elle fait des upserts dans `gold_kpi_quotidien`.

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-kpi
```

Résultat attendu :

- `gold_kpi_quotidien lignes: 56` sur le jeu historique existant peut être retrouvé, mais le nombre doit être contrôlé avec les données réellement présentes.
- 56 observations correspondent à 7 jours × 8 véhicules dans l'audit réel connu.
- Affichage du nombre de mesures, température, conformité, portes et arrêt GRP.

Interprétation :

- PASS : chaque couple `date,id_vehicule` est unique et les agrégats sont cohérents.
- FAIL : doublons de clé, null sur les compteurs essentiels ou valeurs hors sens.
- WARNING : relance du KPI peut mettre à jour les mêmes clés sans changer leur nombre.

## 6.4 Valeurs NULL Gold

**Nom du test** : Qualité des NULL

Requêtes SQL directement utilisables dans un Spark SQL configuré Hudi :

```sql
-- incidents
SELECT count(*) AS lignes_sans_incident_id
FROM gold_incidents_trajet
WHERE incident_id IS NULL;

SELECT count(*) AS lignes_sans_vehicule
FROM gold_incidents_trajet
WHERE id_vehicule IS NULL;

-- KPI
SELECT count(*) AS lignes_sans_cle
FROM gold_kpi_quotidien
WHERE date IS NULL OR id_vehicule IS NULL;

-- risques
SELECT count(*) AS lignes_sans_prediction
FROM gold_risque_panne
WHERE id_vehicule IS NULL
   OR date_prediction IS NULL
   OR score_risque IS NULL;
```

Résultat attendu :

- Zéro pour tous les comptes.

Interprétation :

- PASS : clés et scores essentiels sont complets.
- FAIL : recherche dans l'écriture Hudi correspondante.
- WARNING : aucune commande SQL Shell dédiée n'est fournie dans Compose.

## 6.5 Vérifier les clés Hudi

**Nom du test** : Clés métier

Requêtes SQL :

```sql
-- incidents : incident_id doit être unique
SELECT incident_id, count(*) AS n
FROM gold_incidents_trajet
GROUP BY incident_id
HAVING count(*) > 1;

-- KPI : date + véhicule doit être unique
SELECT date, id_vehicule, count(*) AS n
FROM gold_kpi_quotidien
GROUP BY date, id_vehicule
HAVING count(*) > 1;

-- risques : véhicule + date prédite doit être unique
SELECT id_vehicule, date_prediction, count(*) AS n
FROM gold_risque_panne
GROUP BY id_vehicule, date_prediction
HAVING count(*) > 1;
```

Résultat attendu :

- Chaque requête retourne zéro ligne.

Interprétation :

- PASS : upsert Hudi respecte la clé métier.
- FAIL : relance l'écriture concernée après vérification du record key.
- WARNING : Hudi peut ajouter les anciennes versions dans ses commits sans dupliquer la vue courante.

## 6.6 Vérifier les données persistées dans MinIO

**Nom du test** : Persistance physique Gold

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/gold/gold_incidents_trajet; mc du local/gold/gold_kpi_quotidien; mc du local/gold/gold_risque_panne"
```

Attention : la commande contient volontairement les identifiants par défaut, vérifie qu'ils correspondent à ton environnement.

Résultat attendu :

- Chaque chemin doit avoir une taille supérieure à zéro.
- Chaque table doit avoir plusieurs objets Hudi.

Interprétation :

- PASS : persistance MinIO prouvée.
- FAIL : vérifie MinIO, les credentials et les Spark sessions.
- WARNING : les tailles exactes peuvent évoluer après les upserts.

## 6.7 Vérifier les agrégations Gold

**Nom du test** : Résultats métiers

Requêtes SQL :

```sql
SELECT id_vehicule, count(*) AS n
FROM gold_incidents_trajet
GROUP BY id_vehicule
ORDER BY n DESC;

SELECT date, avg(taux_conformite) AS taux_conformite_moyen,
       sum(nombre_mesures) AS nombre_mesures,
       sum(nombre_incidents) AS nombre_incidents
FROM gold_kpi_quotidien
GROUP BY date
ORDER BY date;

SELECT niveau_risque, count(*) AS n
FROM gold_risque_panne
GROUP BY niveau_risque
ORDER BY n DESC;
```

Résultat attendu :

- Incidents par véhicule.
- KPI par jour.
- Répartition des niveaux de risque.

Interprétation :

- PASS : résultats cohérents avec les données historiques.
- FAIL : table vide ou agrégats non numériques.
- WARNING : l'audit réel peut afficher uniquement les classes ÉLEVÉE et FAIBLE selon les prédictions du modèle courant.

---

# TEST 7 — Vérification du Machine Learning MLlib

## 7.1 Exécuter l'audit ML existant

**Nom du test** : Classement, compte et labels

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-ml
```

Résultat attendu :

- Nombre de lignes Silver.
- Nombre de lignes incidents.
- Types incidents et comptes.
- Comptes train/test historiques du script.
- Comptes par classe dans train/test.
- Dates positives pour les incidents `arret_grp`.

Interprétation :

- PASS : Silver et incidents sont chargés, les classes sont visibles.
- FAIL : aucune table ou labels absents.
- WARNING : ce script présente une section « former same-day » destinée à démontrer l'ancien découpage. Elle ne doit pas être utilisée comme résultat final.

## 7.2 Vérifier le Feature Engineering

**Nom du test** : Six variables obligatoires

Objectif : vérifier que les fonctions réelles produisent les variables suivantes :

- `temperature_moyenne`
- `temperature_std`
- `pente_derive`
- `taux_ouverture_portes`
- `ratio_arret_grp`
- `anciennete_systeme`

Commande PowerShell :

```powershell
C:\Users\hp\AppData\Local\Programs\Python\Python314\python.exe -m compileall -q jobs/student_2/ml
```

Résultat attendu :

- Le modèle utilise exactement ces six colonnes dans `FEATURES`.
- `id_vehicule` n'est pas dans `FEATURES`.

Interprétation :

- PASS : les six variables sont présentes dans `train_model.py`.
- FAIL : une variable est absente ou duplique une donnée future.
- WARNING : ce test compile le code mais ne vérifie pas les statistiques calculées. Utilise `spark-student2-audit-ml` pour les données réelles.

## 7.3 Vérifier les labels D → D+1

**Nom du test** : Anti-fuite des labels

Objectif : contrôler que le label du jour D correspond à une panne le jour D+1.

Lecture du code :

- `jobs/student_2/ml/label_generation.py` utilise `feature_date`.
- Une panne est décalée d'un jour avant sa date d'incident.
- Les features du jour D sont jointes avec cette date de feature.

Commande PowerShell :

```powershell
Get-Content .\jobs\student_2\ml\label_generation.py
Get-Content .\jobs\student_2\ml\feature_engineering.py
Get-Content .\jobs\student_2\ml\train_model.py
```

Résultat attendu :

- Aucun label ne doit être calculé à partir d'une ligne de mesure du jour D+1.
- Aucun test ne doit contenir une ligne future utilisée dans ses features.
- `id_vehicule` doit être exclu des features.

Interprétation :

- PASS : jointure sur `feature_date` uniquement et label décalé.
- FAIL : `prediction_date` sans décalage ou feature provenant du jour cible.
- WARNING : les jours sans mesure ne produisent pas forcément une observation.

## 7.4 Vérifier le découpage temporel

**Nom du test** : Train/Test temporel

Le code réel utilise :

- Train : `feature_date <= 2026-11-05`.
- Test : `feature_date >= 2026-11-06`.

Commande PowerShell :

```powershell
Select-String -Path .\jobs\student_2\ml\train_model.py -Pattern 'feature_date|train =|test ='
```

Résultat attendu :

- Train avec dates 1–5 novembre.
- Test avec dates 6–7 novembre.
- Aucun mélange aléatoire `randomSplit`.

Interprétation :

- PASS : train et test sont disjoints chronologiquement.
- FAIL : une période commune ou aléatoire apparaît.
- WARNING : les résultats restent sensibles au faible nombre de jours.

## 7.5 Exécuter le modèle — ÉCRITURE

**Nom du test** : VectorAssembler, StandardScaler, RandomForest

Cette commande entraîne un modèle, sauvegarde le pipeline, écrit des prédictions Hudi et peut écraser les mêmes clés avec des upserts.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml
```

Résultat attendu :

- `METRICS` avec les quatre métriques.
- `gold_risque_panne lignes:` positif.
- Spark doit sauvegarder le modèle sous `s3a://gold/models/risk_random_forest_v1`.
- Aucun `Traceback` MLlib final.

Interprétation :

- PASS : métriques affichées et Gold risques créé.
- FAIL : `numpy`, Hudi, MinIO ou NaN dans les features.
- WARNING : les anciennes métriques de 100 % ne doivent pas être utilisées comme référence.

Le script doit être réinterprété comme suit :

- Accuracy : proportion globale correcte.
- Precision pondérée : précision des classes pondérée par la fréquence.
- Recall pondéré : rappel des classes pondéré par la fréquence.
- AUC : capacité du modèle à séparer les probabilités positives/négatives.

## 7.6 Vérifier les comptes train/test

**Nom du test** : Nombre d'observations

Il n'existe pas de script séparé qui affiche directement les comptes corrigés du modèle. Les comptes lisibles avant modèle sont disponibles via `spark-student2-audit-ml`, mais ce script contient aussi des comptes historiques same-day pour démontrer l'ancien test.

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-ml
```

Résultat attendu :

- Comptes train/test issus du script dans son ancien découpage.
- Distribution des labels pour chaque période.
- Les comptes exacts du pipeline corrigé D→D+1 ne sont pas imprimés séparément par `train_model.py`.

Interprétation :

- PASS : aucune classe n'est absente par erreur des jeux utilisés.
- FAIL : seulement une classe apparaît dans train ou test.
- WARNING : la section same-day n'est pas un résultat de la version corrigée.

Limitation réelle : pour afficher directement les comptes D→D+1 et les features finales, il faudrait un script d'audit supplémentaire ou une Spark session interactive. Aucun script `evaluate_model.py`, `predict_risk.py` ou script de rechargement n'est présent actuellement.

## 7.7 Vérifier la distribution des prédictions

**Nom du test** : Répartition des classes prédites

Commande PowerShell via l'audit Hudi intégré :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-integration
```

Résultat attendu :

- Répartition `niveau_risque`.
- Au moins les valeurs réellement produites, par exemple `FAIBLE`/`ELEVE` selon le jeu courant.

Requête SQL :

```sql
SELECT classe_predite, count(*) AS nombre
FROM gold_risque_panne
GROUP BY classe_predite;

SELECT niveau_risque, count(*) AS nombre,
       avg(score_risque) AS score_moyen,
       min(score_risque) AS score_min,
       max(score_risque) AS score_max
FROM gold_risque_panne
GROUP BY niveau_risque;
```

Interprétation :

- PASS : les scores sont entre `0` et `1`, les classes sont `0` ou `1`.
- FAIL : scores hors intervalle ou classe autre que 0/1.
- WARNING : une distribution déséquilibrée peut être normale avec les scénarios réels.

## 7.8 Vérifier les prédictions par véhicule

**Nom du test** : Prédictions individuelles

Requête SQL :

```sql
SELECT id_vehicule, date_prediction, score_risque,
       classe_predite, niveau_risque, version_modele
FROM gold_risque_panne
ORDER BY date_prediction, score_risque DESC;
```

Résultat attendu :

- Une ligne par couple véhicule/date de prédiction.
- Score numérique.
- Classe prédite.
- Niveau de risque.
- Version `risk_random_forest_v1`.

Interprétation :

- PASS : 24 lignes peuvent être présentes avec 8 véhicules × 3 prédictions selon les données courantes.
- FAIL : doublons de clé, scores null ou dates incohérentes.
- WARNING : 24 lignes confirme le jeu attendu, pas nécessairement la qualité externe du modèle.

## 7.9 Vérifier la sauvegarde du modèle

**Nom du test** : Modèle MinIO

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/gold/models/risk_random_forest_v1"
```

Résultat attendu :

- Taille supérieure à zéro.
- Plusieurs objets représentant les métadonnées du modèle Spark ML.

Interprétation :

- PASS : modèle sauvegardé.
- FAIL : aucun chemin ou erreur Spark lors de `model.write().overwrite().save(...)`.
- WARNING : ne supprime pas le modèle pour une retest rapide.

## 7.10 Vérifier le rechargement du modèle

**Nom du test** : Rechargement ML

Limitation réelle : aucun script existant ne recharge explicitement `risk_random_forest_v1` avec `PipelineModel.load()`.

Commande disponible :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml
```

Cette commande réentraîne puis sauvegarde le modèle. Elle ne prouve pas un rechargement existant.

Interprétation :

- PASS seulement pour l'entraînement et la sauvegarde.
- FAIL pour un test de recharge tant qu'un script de chargement/prediction absent n'est pas fourni.
- WARNING : un prochain fichier `predict_risk.py` ou une extension de `train_model.py` est nécessaire pour tester le rechargement réellement.

---

# TEST 8 — Vérification du redémarrage Streaming

## 8.1 Vérifier le checkpoint avant arrêt

**Nom du test** : Préparation de reprise

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123; mc du local/checkpoints/student2_incidents"
```

Résultat attendu :

- Le checkpoint existe et contient des objets.

Interprétation :

- PASS : checkpoint présent.
- FAIL : lance une première exécution en mode available-now ou continu.
- WARNING : ne supprime pas les fichiers pour une reprise.

## 8.2 Démarrer le Streaming

**Nom du test** : Premier démarrage

Commande PowerShell :

```powershell
Remove-Item Env:INCIDENT_AVAILABLE_NOW -ErrorAction SilentlyContinue
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents
```

Résultat attendu :

- Spark reste actif.
- Les micro-batches utilisent le même checkpoint.
- Le terminal reste ouvert comme processus Streaming.

Interprétation :

- PASS : la requête Spark attend de nouveaux événements.
- FAIL : exception Kafka, S3A ou Hudi.
- WARNING : Ctrl+C est le mode d'arrêt propre attendu.

## 8.3 Arrêter proprement

**Nom du test** : Arrêt contrôlé

Dans le terminal où Spark Streaming tourne :

- Appuie sur `Ctrl+C`.
- Attends la fin du conteneur.
- Ne ferme pas brutalement Docker Desktop.

Résultat attendu :

- Spark termine le batch en cours.
- Le conteneur revient à Exited ou est supprimé par `--rm`.
- Le checkpoint reste dans MinIO.

Interprétation :

- PASS : aucun message « checkpoint deleted » et aucun redémarrage concurrent.
- FAIL : Docker stop brutal peut laisser les commits Kafka non traités, mais le checkpoint doit permettre la reprise.
- WARNING : n'efface jamais le checkpoint pour « corriger » un restart.

## 8.4 Redémarrer avec le même checkpoint

**Nom du test** : Deuxième démarrage

Commande PowerShell :

```powershell
Remove-Item Env:INCIDENT_AVAILABLE_NOW -ErrorAction SilentlyContinue
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-incidents
```

Résultat attendu :

- Spark récupère les offsets enregistrés dans le checkpoint.
- Les anciens offsets ne sont pas rejoués entièrement.
- Les nouveaux messages seulement sont traités.

Interprétation :

- PASS : reprise sans doublon visible avec le même `msg_id`.
- FAIL : erreur checkpoint incompatible ou relecture de tous les anciens offsets.
- WARNING : si Kafka a été recréé ou vidé, le checkpoint peut rencontrer `failOnDataLoss=false`, mais ne supprime pas les offsets manuellement.

## 8.5 Publier un message après redémarrage

**Nom du test** : Nouvel offset après redémarrage

Dans un second terminal :

```powershell
$restartLine = 'V998|' + '{"msg_id":"AUDIT-RESTART-20261208-1","id_vehicule":"V998","ts":"2026-12-08T12:30:00Z","temperature":99.0,"porte_ouverte":true,"groupe_froid_actif":false,"lat":39.91,"lon":116.31,"type_produit":"frais","anciennete_jours":901}'
$restartLine | docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic temperature_transport --property 'parse.key=true' --property 'key.separator=|'
```

Résultat attendu :

- Le Streaming redémarré reçoit une seule occurrence du nouveau `msg_id`.
- Un micro-batch affiche au moins une mesure valide.
- Les anciens offsets ne sont pas traités une nouvelle fois.

Interprétation :

- PASS : nouvelle mesure reçue une fois après redémarrage.
- FAIL : aucun nouveau micro-batch malgré Kafka accessible.
- WARNING : le timestamp `2026-12-08T12:30:00Z` doit être cohérent avec l'état attendu du watermark.

---

# TEST 9 — Vérification de l'intégration Étudiant 3

## 9.1 Exécuter l'audit d'intégration

**Nom du test** : Accès Spark aux vues Gold

Commande PowerShell :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-integration
```

Résultat attendu :

- `gold_incidents_trajet ROWS` positif.
- `gold_kpi_quotidien ROWS` positif.
- `gold_risque_panne ROWS` positif.
- Résumé incidents par véhicule.
- Résumé KPI par date.
- Répartition des niveaux de risque.

Interprétation :

- PASS : tables lisibles via une Spark session Hudi avec des vues temporaires.
- FAIL : un appel Hudi échoue ou une table est absente.
- WARNING : les vues temporaires disparaissent à la fin de la Spark session; l'interface permanente nécessite une configuration Étudiant 3.

## 9.2 Vérifier les requêtes SQL fournies

**Nom du test** : Requêtes Grafana

Objectif : vérifier que les fichiers SQL existants peuvent être utilisés comme source de requêtes.

Commande PowerShell :

```powershell
Get-Content .\jobs\student_2\sql\incidents_analysis.sql
Get-Content .\jobs\student_2\sql\kpi_analysis.sql
Get-Content .\jobs\student_2\sql\risk_analysis.sql
```

Résultat attendu :

- Incidents par véhicule.
- Incidents par journée.
- Durée moyenne des dépassements.
- Taux de conformité.
- Véhicules exposés.
- Températures.
- Risques.
- Comparaison incidents/réels/prédits.

Interprétation :

- PASS : les fichiers sont lisibles et les noms de tables correspondent aux Gold réels.
- FAIL : une colonne SQL ne correspond pas au schéma Hudi réel.
- WARNING : Grafana ne peut pas être configuré tant qu'un source Spark, Thrift ou JDBC compatible n'est fourni.

## 9.3 Vérifier le contrat Étudiant 3

**Nom du test** : Documentation d'intégration

Commande PowerShell :

```powershell
Get-Content .\jobs\student_2\INTEGRATION_ETUDIANT_3.md
```

Résultat attendu :

- Chemins Hudi incidents/KPI/risque.
- Colonnes de référence.
- Services Spark à lancer.
- Absence de fonctionnalité Airflow ou Grafana créée dans l'étudiant 2.

Interprétation :

- PASS : contrat conforme aux tables produites.
- FAIL : chemin ou colonne obsolète.
- WARNING : ce document est contractuel, pas un connecteur Grafana opérationnel.

## 9.4 Vérifier les données pour les alertes

**Nom du test** : Champs minimaux des alertes

Requête conceptuelle :

```sql
SELECT id_vehicule, date_prediction, score_risque,
       niveau_risque, classe_predite, version_modele
FROM gold_risque_panne
WHERE niveau_risque IN ('ELEVE', 'MOYEN')
ORDER BY score_risque DESC;
```

Résultat attendu :

- Les champs permettent une alerte avec véhicule, date, niveau et score.
- Les colonnes ne doivent pas contenir de NULL.

Interprétation :

- PASS : une alerte peut être construite.
- FAIL : score ou niveau manque.
- WARNING : aucun système d'alerte n'est fourni par l'Étudiant 2.

## 9.5 Vérifier les KPI pour les DAGs

**Nom du test** : Interface batch

Requête SQL :

```sql
SELECT date, id_vehicule, nombre_mesures,
       temperature_moyenne, temperature_min, temperature_max,
       taux_conformite, nombre_incidents,
       nombre_ouvertures_portes, duree_arret_grp_secondes
FROM gold_kpi_quotidien
ORDER BY date, id_vehicule;
```

Résultat attendu :

- Colonnes exploitables sans Spark interne.
- Une clé `(date,id_vehicule)` stable.

Interprétation :

- PASS : source adaptée à Airflow pour le snapshot quotidien.
- FAIL : NULL sur une clé ou résultat absent.
- WARNING : Hudi doit être lu avec les packages compatibles dans tout DAG Spark externe.

---

# TEST 10 — Vérification complète bout en bout

## 10.1 Vérification sans injection supplémentaire

**Nom du test** : Parcours historique existant

Objectif : suivre les données déjà disponibles sans rejouer de nouveau les 164585 messages.

Ordre recommandé :

```powershell
# 1. Ingestion Docker
docker compose -f docker-compose.ingestion.yml up -d

# 2. Contrôle Silver
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-controle

# 3. Validation Streaming historique
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-validate-stream

# 4. Audit des tables Gold
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-hudi

# 5. Audit ML
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-ml

# 6. Modèle ML — ÉCRITURE
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml

# 7. Intégration SQL
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-audit-integration
```

Résultat attendu :

- Infrastructure stable.
- Silver valide.
- Incidents historiques comparés.
- Trois Gold accessibles.
- Modèle entraîné et prédictions écrites.
- Requêtes SQL accessibles.

Interprétation :

- PASS : tous les composants ont une preuve réelle de lecture ou d'écriture.
- FAIL : arrêter à la première erreur et ne pas poursuivre aveuglément les étapes suivantes.
- WARNING : chaque service peut nécessiter plusieurs minutes au premier téléchargement Ivy.

## 10.2 Parcours MQTT réel — ÉCRITURE OPTIONNELLE

**Nom du test** : MQTT → Kafka → Bronze → Silver

Cette procédure modifie les données Kafka, Bronze et Silver. À utiliser seulement si tu veux une nouvelle mesure réelle.

Terminal 1 — pont MQTT vers Kafka :

```powershell
python bridge\mqtt_to_kafka.py
```

Terminal 2 — Bronze en streaming :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml up spark-bronze
```

Terminal 3 — simulateur court :

```powershell
python simulator\simulator.py --vehicules 1 --no-sleep --duration-h 1 --step 30 --truth verite_terrain.jsonl
```

Le `duration-h 1` équivaut à 120 mesures pour une seule voiture avec `step=30`, sans attendre le temps réel.

Terminal 4 — traitement Silver incrémental :

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-silver
```

Vérifier ensuite :

```powershell
# Kafka
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic temperature_transport --from-beginning --property print.key=true --max-messages 5

# Silver
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-controle

# Streaming incidents
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-validate-stream

# KPI
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-gold-kpi

# MLlib
docker compose -f docker-compose.ingestion.yml -f docker-compose.spark.yml run --rm spark-student2-ml
```

Résultat attendu :

- MQTT publie une mesure.
- Kafka reçoit la même clé `id_vehicule`.
- Bronze conserve une ligne.
- Silver déduplique et nettoie la ligne.
- Streaming Hudi détecte ou conserve l'état selon les seuils.
- Gold KPI agrège la journée.
- Gold risque reçoit la prédiction si les données sont suffisamment complètes.

Interprétation :

- PASS : la même `msg_id` peut être suivie entre Kafka/Bronze/Silver.
- FAIL : arrêter chaque étape en présence d'une exception ou d'une absence de données.
- WARNING : l'entraînement ML avec seulement une voiture peut être insuffisant et ne doit pas être évalué comme un jeu complet.

## 10.3 Arrêter proprement les processus bout en bout

Dans les terminaux :

- Arrête le simulateur avec `Ctrl+C`.
- Arrête le pont MQTT avec `Ctrl+C`.
- Arrête le Streaming Bronze avec `Ctrl+C` ou via Docker Desktop.
- Ne supprime pas les buckets, checkpoints ou tables.

Commande PowerShell pour observer les conteneurs restants :

```powershell
docker compose -f docker-compose.ingestion.yml ps -a
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Interprétation :

- PASS : seuls les services persistants sont attendus.
- FAIL : un job Spark reste actif après un arrêt demandé ; utilise Ctrl+C ou arrête son conteneur par nom uniquement.
- WARNING : ne lance pas plusieurs Streaming Bronze ou Étudiant 2 sur le même checkpoint.

# Grille finale PASS / FAIL / WARNING

## PASS global

- Docker, Kafka, MQTT, MinIO démarrent.
- Topic `temperature_transport` contient les messages attendus.
- Silver contient des clés uniques et aucun doublon `msg_id`.
- Streaming traite les micro-batches et persiste un checkpoint.
- Les trois tables Gold sont lisibles avec les clés Hudi attendues.
- Le modèle sauvegarde le pipeline et écrit des prédictions.
- Les requêtes SQL retournent des agrégats cohérents.

## FAIL bloquant

- Kafka ne répond pas sur `kafka:29092`.
- Bronze/Silver absent ou illisible.
- Exception Hudi ou Hadoop AWS au démarrage Spark.
- Checkpoint absent après le premier Streaming.
- Gold Hudi vide malgré des données Silver disponibles.
- Modèle n'affiche aucune métrique ou aucune ligne Gold risque.

## WARNING

- Warning Spark uniquement, sans erreur métier.
- Les données de test sont très petites.
- Les 100 % ne sont pas conservés comme référence sans test anti-fuite.
- Un composant Grafana/Airflow réel n'est pas fourni par l'Étudiant 2.
- Les fenêtres glissantes auxiliaires ne sont pas intégrées au Streaming principal.
- Le rechargement du PipelineModel n'est pas couvert par un script existant.

# Document de test produit

Le document est disponible ici :

`C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain\GUIDE_TESTS_MANUELS_ETUDIANT2.md`

Pour commencer :

1. `Set-Location C:\Users\hp\Desktop\master_iise_s3\big_data\coldchain`
2. `docker compose -f docker-compose.ingestion.yml up -d`
3. Suivre les tests dans l'ordre, sans lancer les sections ÉCRITURE tant que tu ne veux pas produire de nouvelles données.
