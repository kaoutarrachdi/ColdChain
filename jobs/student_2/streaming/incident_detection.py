"""Streaming incident detection for Kafka topic temperature_transport.

Compatible with Spark 3.5.1 / Hudi 0.15.0. Uses event-time, 10-minute watermark,
deduplication by msg_id, and a persistent Hudi state table through foreachBatch.
"""

import os
import hashlib
from datetime import datetime, timezone
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config import (S3_ENDPOINT, S3_USER, S3_PASS, KAFKA_BOOTSTRAP, KAFKA_TOPIC,
                           INCIDENT_PATH, INCIDENT_STATE_PATH, TEMP_INCIDENT_MINUTES,
                           DOOR_INCIDENT_MINUTES, GRP_INCIDENT_MINUTES, SAMPLING_SECONDS)
from common.spark_session import build_spark
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, date_format, when
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               BooleanType, IntegerType, TimestampType)

from state_management import load_last_states, merge_vehicle_states


KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "temperature_transport")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"
STATE_PATH = "s3a://gold/incident_state/"
CHECKPOINT = "s3a://checkpoints/student2_incidents/"

TEMP_DURATION_MINUTES = int(os.environ.get("TEMP_INCIDENT_MINUTES", "5"))
DOOR_DURATION_MINUTES = int(os.environ.get("DOOR_INCIDENT_MINUTES", "10"))
GRP_DURATION_MINUTES = int(os.environ.get("GRP_INCIDENT_MINUTES", "10"))
WATERMARK = os.environ.get("INCIDENT_WATERMARK", "10 minutes")

SCHEMA = StructType([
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


def stable_incident_id(vehicle, incident_type, start_ts):
    raw = "%s|%s|%s" % (vehicle, incident_type, start_ts.isoformat())
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:24]


def hudi_options(table_name, record_key, partition_field):
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.keygenerator.class": (
            "org.apache.hudi.keygen.ComplexKeyGenerator"
            if "," in record_key else "org.apache.hudi.keygen.SimpleKeyGenerator"),
        "hoodie.datasource.write.precombine.field": "updated_ts",
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }


def _seconds_between(start, end):
    if start is None or end is None:
        return 0
    return max(0, int((end - start).total_seconds()))


def process_microbatch(batch_df, batch_id):
    """Analyse un micro-batch, déduplique, puis upsert les incidents et états."""
    spark = batch_df.sparkSession
    valid = (batch_df.filter(col("id_vehicule").isNotNull())
             .filter(col("ts").isNotNull())
             .filter(col("temperature").isNotNull())
             .filter(col("type_produit").isin("frais", "surgele"))
             .dropDuplicates(["msg_id"])
             .withColumn("t_min", when(col("type_produit") == "frais", 0.0).otherwise(-25.0))
             .withColumn("t_max", when(col("type_produit") == "frais", 4.0).otherwise(-18.0))
             .withColumn("hors_plage", (col("temperature") < col("t_min")) | (col("temperature") > col("t_max"))))

    n_valid = valid.count()
    if n_valid == 0:
        print("[student2] micro-batch %d: aucune mesure valide" % batch_id)
        return

    try:
        states = load_last_states(spark)
    except AnalysisException:
        states = spark.createDataFrame([], "id_vehicule string, temp_start timestamp, temp_count long, door_start timestamp, door_count long, grp_start timestamp, grp_count long, last_ts timestamp, updated_ts timestamp")
    except Exception:
        import traceback
        traceback.print_exc()
        print("[student2] ERROR: real incident-state read failure", file=sys.stderr)
        raise

    state_map = {}
    for r in states.collect():
        state_map[r["id_vehicule"]] = r.asDict(recursive=True)

    incidents = []
    new_states = []

    vehicles = valid.groupBy("id_vehicule").agg({"ts": "max"}).collect()
    for vehicle_row in vehicles:
        vehicle = vehicle_row["id_vehicule"]
        rows = (valid.filter(col("id_vehicule") == vehicle)
                .orderBy("ts").collect())

        old = state_map.get(vehicle, {})
        temp_start = old.get("temp_start")
        temp_count = int(old.get("temp_count") or 0)
        door_start = old.get("door_start")
        door_count = int(old.get("door_count") or 0)
        grp_start = old.get("grp_start")
        grp_count = int(old.get("grp_count") or 0)
        last_ts = old.get("last_ts")

        temp_min = None
        temp_max = None
        lat = None
        lon = None

        for r in rows:
            ts = r["ts"]
            temp = r["temperature"]
            lat = r["lat"]
            lon = r["lon"]
            hors = bool(r["hors_plage"])
            porte = bool(r["porte_ouverte"])
            grp_actif = bool(r["groupe_froid_actif"])

            if hors:
                if temp_start is None:
                    temp_start = ts
                    temp_count = 0
                    temp_min = temp
                    temp_max = temp
                temp_count += 1
                temp_min = temp if temp_min is None else min(temp_min, temp)
                temp_max = temp if temp_max is None else max(temp_max, temp)
                if _seconds_between(temp_start, ts) >= TEMP_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "temperature_hors_plage", temp_start),
                        "id_vehicule": vehicle,
                        "type_incident": "temperature_hors_plage",
                        "date_debut": temp_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(temp_start, ts),
                        "temperature_min": temp_min,
                        "temperature_max": temp_max,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "OUVERT",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
            else:
                if temp_start is not None and _seconds_between(temp_start, ts) >= TEMP_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "temperature_hors_plage", temp_start),
                        "id_vehicule": vehicle,
                        "type_incident": "temperature_hors_plage",
                        "date_debut": temp_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(temp_start, ts),
                        "temperature_min": temp_min,
                        "temperature_max": temp_max,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "FERME",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
                temp_start = None
                temp_count = 0
                temp_min = None
                temp_max = None

            if porte:
                if door_start is None:
                    door_start = ts
                    door_count = 0
                door_count += 1
                if _seconds_between(door_start, ts) >= DOOR_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "porte_ouverte", door_start),
                        "id_vehicule": vehicle,
                        "type_incident": "porte_ouverte",
                        "date_debut": door_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(door_start, ts),
                        "temperature_min": temp,
                        "temperature_max": temp,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "OUVERT",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
            elif door_start is not None:
                if _seconds_between(door_start, ts) >= DOOR_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "porte_ouverte", door_start),
                        "id_vehicule": vehicle,
                        "type_incident": "porte_ouverte",
                        "date_debut": door_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(door_start, ts),
                        "temperature_min": temp,
                        "temperature_max": temp,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "FERME",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
                door_start = None
                door_count = 0

            if not grp_actif:
                if grp_start is None:
                    grp_start = ts
                    grp_count = 0
                grp_count += 1
                if _seconds_between(grp_start, ts) >= GRP_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "arret_grp", grp_start),
                        "id_vehicule": vehicle,
                        "type_incident": "arret_grp",
                        "date_debut": grp_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(grp_start, ts),
                        "temperature_min": temp,
                        "temperature_max": temp,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "OUVERT",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
            elif grp_start is not None:
                if _seconds_between(grp_start, ts) >= GRP_DURATION_MINUTES * 60:
                    incidents.append({
                        "incident_id": stable_incident_id(vehicle, "arret_grp", grp_start),
                        "id_vehicule": vehicle,
                        "type_incident": "arret_grp",
                        "date_debut": grp_start,
                        "date_fin": ts,
                        "duree_incident": _seconds_between(grp_start, ts),
                        "temperature_min": temp,
                        "temperature_max": temp,
                        "latitude": lat,
                        "longitude": lon,
                        "statut": "FERME",
                        "updated_ts": ts,
                        "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
                    })
                grp_start = None
                grp_count = 0

            last_ts = ts

        new_states.append((vehicle, temp_start, temp_count, door_start, door_count,
                           grp_start, grp_count, last_ts, last_ts))

    if incidents:
        incident_df = spark.createDataFrame(incidents)
        incident_df.write.format("hudi").options(**hudi_options(
            "gold_incidents_trajet", "incident_id", "date")).mode("append").save(INCIDENT_PATH)

    if new_states:
        state_df = spark.createDataFrame(new_states, "id_vehicule string, temp_start timestamp, temp_count long, door_start timestamp, door_count long, grp_start timestamp, grp_count long, last_ts timestamp, updated_ts timestamp")
        state_df.write.format("hudi").options(**hudi_options(
            "incident_state", "id_vehicule", "id_vehicule")).mode("append").save(STATE_PATH)

    print("[student2] micro-batch %d: %d mesures valides, %d incidents/maj" %
          (batch_id, n_valid, len(incidents)))


def main():
    spark = build_spark("student2_incident_stream")
    spark.sparkContext.setLogLevel("WARN")

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false")
              .load())

    decoded = (stream.select(col("value").cast("string").alias("raw"))
               .withColumn("data", from_json(col("raw"), SCHEMA))
               .select("data.*")
               .withColumn("ts", to_timestamp(col("ts")))
               .withWatermark("ts", WATERMARK)
               .dropDuplicates(["msg_id"]))

    available_now = os.environ.get("INCIDENT_AVAILABLE_NOW") == "1"
    query = (decoded.writeStream
             .foreachBatch(process_microbatch)
             .option("checkpointLocation", CHECKPOINT)
             .outputMode("update")
             .trigger(**({"availableNow": True} if available_now else {"processingTime": "30 seconds"}))
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
