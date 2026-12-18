"""Rebuild stable incident episodes from the Silver event-time history.

This batch path is for historical backfills. It does not touch the streaming
checkpoint, and it upserts the same stable incident IDs as the streaming job.
"""
import os
import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql.functions import (
    col, lag, lit, when, sum as spark_sum, min as spark_min,
    max as spark_max, max_by, unix_timestamp, udf,
    date_format, row_number,
)
from pyspark.sql.types import StringType

JOBS = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(JOBS))
from common.spark_session import build_spark
from common.config import SILVER_PATH, INCIDENT_PATH, SAMPLING_SECONDS
from student_2.gold.hudi_config import hudi_options
from student_2.streaming.incident_core import stable_incident_id

THRESHOLDS = {
    "temperature_hors_plage": int(os.environ.get("TEMP_INCIDENT_MINUTES", "5")) * 60,
    "porte_ouverte": int(os.environ.get("DOOR_INCIDENT_MINUTES", "10")) * 60,
    "arret_grp": int(os.environ.get("GRP_INCIDENT_MINUTES", "10")) * 60,
}
MAX_GAP_SECONDS = SAMPLING_SECONDS * 10


def _stable_id(vehicle, incident_type, start_ts):
    return stable_incident_id(vehicle, incident_type, start_ts) if start_ts is not None else None


stable_id_udf = udf(_stable_id, StringType())


def episodes_for_type(silver, incident_type, active_expr, threshold_seconds):
    order = Window.partitionBy("id_vehicule").orderBy("ts")
    marked = (silver
        .withColumn("__active", active_expr.cast("int"))
        .withColumn("__prev_active", lag("__active").over(order))
        .withColumn("__prev_ts", lag("ts").over(order))
        .withColumn("__gap", unix_timestamp("ts") - unix_timestamp("__prev_ts"))
        .withColumn("__new_episode", when(
            (col("__active") == 1) & (
                col("__prev_active").isNull() | (col("__prev_active") == 0) |
                (col("__gap") <= 0) | (col("__gap") > MAX_GAP_SECONDS)
            ), 1
        ).otherwise(0))
        .withColumn("__episode", spark_sum("__new_episode").over(
            order.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
        .filter(col("__active") == 1))

    grouped = (marked.groupBy("id_vehicule", "__episode")
        .agg(spark_min("ts").alias("date_debut"),
             spark_max("ts").alias("date_fin"),
             spark_min("temperature").alias("temperature_min"),
             spark_max("temperature").alias("temperature_max"),
             max_by("lat", "ts").alias("latitude"),
             max_by("lon", "ts").alias("longitude"))
        .withColumn("duree_incident", unix_timestamp("date_fin") - unix_timestamp("date_debut"))
        .filter(col("duree_incident") >= lit(threshold_seconds)))

    latest_order = Window.partitionBy("id_vehicule").orderBy(col("ts").desc())
    latest = (silver.withColumn("__rn", row_number().over(latest_order))
              .filter(col("__rn") == 1)
              .select("id_vehicule", col("ts").alias("__latest_ts"),
                      active_expr.cast("int").alias("__latest_active")))
    return (grouped.join(latest, "id_vehicule", "left")
        .withColumn("incident_id", stable_id_udf(col("id_vehicule"), lit(incident_type), col("date_debut")))
        .withColumn("type_incident", lit(incident_type))
        .withColumn("statut", when(
            (col("date_fin") == col("__latest_ts")) & (col("__latest_active") == 1), "OUVERT"
        ).otherwise("FERME"))
        .withColumn("updated_ts", col("date_fin"))
        .withColumn("date", date_format(col("date_debut"), "yyyy-MM-dd"))
        .drop("__episode", "__latest_ts", "__latest_active"))


def main():
    spark = build_spark("rebuild_incidents_from_silver")
    spark.sparkContext.setLogLevel("WARN")
    silver = spark.read.format("hudi").load(SILVER_PATH)
    expressions = {
        "temperature_hors_plage": col("hors_plage"),
        "porte_ouverte": col("porte_ouverte"),
        "arret_grp": ~col("groupe_froid_actif"),
    }
    batches = [episodes_for_type(silver, name, expr, THRESHOLDS[name])
               for name, expr in expressions.items()]
    incidents = batches[0]
    for batch in batches[1:]:
        incidents = incidents.unionByName(batch)
    count = incidents.count()
    if count:
        (incidents.write.format("hudi")
         .options(**hudi_options("gold_incidents_trajet", "incident_id", "updated_ts", "date"))
         .mode("append").save(INCIDENT_PATH))
    print(f"BACKFILL_INCIDENTS_UPSERTED {count}")
    spark.stop()


if __name__ == "__main__":
    main()