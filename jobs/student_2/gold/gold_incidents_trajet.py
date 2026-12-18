"""Lecture/déduplication de gold_incidents_trajet et exposition Hudi stable."""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")


def build_spark():
    return (SparkSession.builder.appName("gold_incidents_trajet")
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


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    incidents = spark.read.format("hudi").load(INCIDENT_PATH)
    stable = incidents.dropDuplicates(["incident_id"])
    print("gold_incidents_trajet lignes:", stable.count())
    stable.groupBy("type_incident").count().orderBy("type_incident").show(truncate=False)
    stable.groupBy("id_vehicule").count().orderBy("id_vehicule").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
