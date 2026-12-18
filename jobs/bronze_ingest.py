"""
Job Spark Structured Streaming : Kafka (temperature_transport) -> Bronze (Parquet sur MinIO).
Bronze = donnees brutes conservees telles quelles (+ metadonnees Kafka), sans nettoyage.
"""
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, date_format, coalesce, lit, current_timestamp
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               BooleanType, IntegerType)

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "temperature_transport")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
BRONZE_ONCE = os.environ.get("BRONZE_ONCE") == "1"   # 1 = traite tout ce qui est disponible puis s'arrete
BRONZE_PATH = "s3a://bronze/temperature/"
CHECKPOINT = "s3a://checkpoints/bronze_temperature/"

schema = StructType([
    StructField("msg_id", StringType()),
    StructField("id_vehicule", StringType()),
    StructField("ts", StringType()),
    StructField("temperature", DoubleType()),
    StructField("porte_ouverte", BooleanType()),
    StructField("groupe_froid_actif", BooleanType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("type_produit", StringType()),
    StructField("anciennete_jours", IntegerType()),
])

spark = (SparkSession.builder.appName("bronze_ingest")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_USER)
         .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

for attempt in range(1,31):
    try:
        brut = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA)
                .option("subscribe", TOPIC)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false")
                .load())
        break
    except Exception as exc:
        print(f"[bronze] Kafka indisponible, nouvel essai {attempt}/30: {exc}", flush=True)
        if attempt == 30:
            raise RuntimeError("Kafka reste inaccessible après 30 tentatives") from exc
        time.sleep(2)

bronze = (brut
          .select(col("value").cast("string").alias("raw"),
                  col("partition").alias("kafka_partition"),
                  col("offset").alias("kafka_offset"),
                  col("timestamp").alias("kafka_ts"))
          .withColumn("data", from_json(col("raw"), schema))
          .select("raw", "kafka_partition", "kafka_offset", "kafka_ts", "data.*")
          .withColumn("ts_event", to_timestamp(col("ts")))
          .withColumn("ingest_ts", current_timestamp())
          # messages illisibles conserves dans la partition 'invalide' (aucune perte en Bronze)
          .withColumn("date", coalesce(date_format(col("ts_event"), "yyyy-MM-dd"), lit("invalide"))))

query = (bronze.writeStream
         .format("parquet")
         .option("path", BRONZE_PATH)
         .option("checkpointLocation", CHECKPOINT)
         .partitionBy("date")
         .outputMode("append")
         .trigger(**({"availableNow": True} if BRONZE_ONCE else {"processingTime": "10 seconds"}))
         .start())
query.awaitTermination()
