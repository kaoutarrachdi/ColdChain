"""Vérifie l'accessibilité Hudi et l'exécution minimale des vues SQL."""

import os
from pyspark.sql import SparkSession

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")

spark = (SparkSession.builder.appName("audit_integration_student3")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_USER)
         .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

tables = {
    "gold_incidents_trajet": "s3a://gold/gold_incidents_trajet/",
    "gold_kpi_quotidien": "s3a://gold/gold_kpi_quotidien/",
    "gold_risque_panne": "s3a://gold/gold_risque_panne/",
}
for name, path in tables.items():
    df = spark.read.format("hudi").load(path)
    df.createOrReplaceTempView(name)
    print(name, "ROWS", df.count(), "COLUMNS", len(df.columns))

print("INCIDENTS_PER_VEHICLE")
spark.sql("""SELECT id_vehicule, count(*) AS n
              FROM gold_incidents_trajet GROUP BY id_vehicule ORDER BY n DESC""").show(20, truncate=False)
print("KPI_DAILY")
spark.sql("""SELECT date, avg(taux_conformite) AS taux,
                     sum(nombre_incidents) AS incidents
              FROM gold_kpi_quotidien GROUP BY date ORDER BY date""").show(20, truncate=False)
print("RISK_DISTRIBUTION")
spark.sql("""SELECT niveau_risque, count(*) AS n
              FROM gold_risque_panne GROUP BY niveau_risque ORDER BY n DESC""").show(20, truncate=False)
spark.stop()
