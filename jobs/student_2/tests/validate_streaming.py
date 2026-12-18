"""Validation Spark du résultat Streaming contre les données réelles de vérité."""

import json
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"
TRUTH = os.environ.get("TRUTH_FILE", "/opt/data/verite_historique.jsonl")

spark = (SparkSession.builder.appName("validate_student2_streaming")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_USER)
         .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

incidents = spark.read.format("hudi").load(INCIDENT_PATH).cache()
rows = incidents.collect()

print("=" * 78)
print("VALIDATION STREAMING ÉTUDIANT 2")
print("=" * 78)
print("Incidents/versions Hudi lus:", len(rows))
print("Clés incident_id distinctes:", incidents.select("incident_id").distinct().count())
print("Véhicules:", incidents.select("id_vehicule").distinct().count())
print("Types:")
incidents.groupBy("type_incident").count().orderBy("type_incident").show(truncate=False)

by_type = {r["type_incident"]: r["count"] for r in incidents.groupBy("type_incident").count().collect()}
print("Nombre par type:", by_type)

if os.path.exists(TRUTH):
    events = [json.loads(line) for line in open(TRUTH, encoding="utf-8") if line.strip()]
    open_events = {}
    intervals = []
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    for event in events:
        key = (event["id_vehicule"], event["evenement"])
        ts = datetime.strptime(event["ts"], fmt)
        if event["phase"] == "debut":
            open_events[key] = ts
        elif key in open_events:
            intervals.append((key[0], key[1], open_events.pop(key), ts))

    detected = 0
    for vehicle, event_type, start, end in intervals:
        detected_type = "porte_ouverte" if event_type == "porte_longue" else ("arret_grp" if event_type == "panne_groupe" else "temperature_hors_plage")
        candidates = incidents.filter((col("id_vehicule") == vehicle) & (col("type_incident") == detected_type)).collect()
        overlap = any(r["date_debut"] and r["date_fin"] and r["date_debut"] <= end and r["date_fin"] >= start for r in candidates)
        if event_type == "derive":
            overlap = bool(candidates)
        detected += int(overlap)
    print("Intervalles vérité vérifiés:", len(intervals))
    print("Intervalles avec incident Hudi détecté:", detected)
else:
    print("Fichier vérité non trouvé:", TRUTH)

print("=" * 78)
spark.stop()
