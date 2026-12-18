"""Audit reproductible des schémas, clés, partitions et doublons Hudi."""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
TABLES = {
    "silver_mesures": ("s3a://silver/silver_mesures/", ["id_vehicule", "ts"]),
    "gold_incidents_trajet": ("s3a://gold/gold_incidents_trajet/", ["incident_id"]),
    "gold_kpi_quotidien": ("s3a://gold/gold_kpi_quotidien/", ["date", "id_vehicule"]),
    "gold_risque_panne": ("s3a://gold/gold_risque_panne/", ["id_vehicule", "date_prediction"]),
}

spark = (SparkSession.builder.appName("audit_hudi_student2")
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

for name, (path, keys) in TABLES.items():
    print("=" * 78)
    print("TABLE", name)
    try:
        df = spark.read.format("hudi").load(path)
        print("SCHEMA:")
        df.printSchema()
        df = df.dropDuplicates(keys)
        print("ROWS:", df.count())
        print("DISTINCT_BUSINESS_KEYS:", df.select(*keys).distinct().count())
        print("DUPLICATE_BUSINESS_KEYS:", df.count() - df.select(*keys).distinct().count())
        print("PARTITIONS:", sorted([r[0] for r in df.select("date").distinct().collect()]) if "date" in df.columns else "n/a")
        df.groupBy(*keys).agg(count("*").alias("n")).filter(col("n") > 1).limit(10).show(truncate=False)
        df.orderBy(*keys).show(5, truncate=False)
    except Exception as exc:
        print("AUDIT_ERROR:", type(exc).__name__, str(exc).splitlines()[0])

spark.stop()
