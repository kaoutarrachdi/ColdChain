"""Audit ML reproductible : comptes, labels, déséquilibre, split temporel."""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, date_add, to_date, lit

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
SILVER_PATH = "s3a://silver/silver_mesures/"
INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"

spark = (SparkSession.builder.appName("audit_ml_student2")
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

silver = spark.read.format("hudi").load(SILVER_PATH)
incidents = spark.read.format("hudi").load(INCIDENT_PATH).dropDuplicates(["incident_id"])

print("=" * 78)
print("AUDIT MACHINE LEARNING")
print("=" * 78)
print("Silver rows:", silver.count())
print("Incident rows:", incidents.count())
print("Incident types:")
incidents.groupBy("type_incident").count().orderBy("type_incident").show(truncate=False)

# Labels existants (same-day): accounting only, used to measure the former design.
vehicle_days = (silver.withColumn("prediction_date", date_format(col("ts"), "yyyy-MM-dd"))
                .select("id_vehicule", "prediction_date").distinct())
positive_same_day = (incidents.filter(col("type_incident") == "arret_grp")
                     .withColumn("prediction_date", date_format(col("date_debut"), "yyyy-MM-dd"))
                     .select("id_vehicule", "prediction_date").distinct()
                     .withColumn("label", lit(1)))
same_day = (vehicle_days.join(positive_same_day, ["id_vehicule", "prediction_date"], "left")
            .fillna({"label": 0}))
print("Former same-day labels:")
same_day.groupBy("prediction_date", "label").count().orderBy("prediction_date", "label").show(30, truncate=False)
print("Former train rows (through 2026-11-05):", same_day.filter(col("prediction_date") <= "2026-11-05").count())
print("Former test rows (from 2026-11-06):", same_day.filter(col("prediction_date") >= "2026-11-06").count())
print("Former train class counts:")
same_day.filter(col("prediction_date") <= "2026-11-05").groupBy("label").count().show()
print("Former test class counts:")
same_day.filter(col("prediction_date") >= "2026-11-06").groupBy("label").count().show()

# Forward labels: predict incidents on date D using features from date D-1.
dates = silver.withColumn("feature_date", date_format(col("ts"), "yyyy-MM-dd")).select("feature_date").distinct()
positive_next_day = (incidents.filter(col("type_incident") == "arret_grp")
                     .withColumn("prediction_date", date_format(col("date_debut"), "yyyy-MM-dd"))
                     .select("id_vehicule", "prediction_date").distinct()
                     .withColumn("label", lit(1)))
print("Forward labels for date D vs vehicle-day D-1:")
print("Positive dates:")
positive_next_day.groupBy("prediction_date").count().orderBy("prediction_date").show(30, truncate=False)

spark.stop()
