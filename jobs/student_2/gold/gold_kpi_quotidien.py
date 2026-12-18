"""Construit gold_kpi_quotidien depuis silver_mesures et gold_incidents_trajet."""

import os
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common.config import SAMPLING_SECONDS, SILVER_PATH, INCIDENT_PATH, KPI_PATH
from common.spark_session import build_spark
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, count, avg, min as smin, max as smax,
                                   sum as ssum, when, date_format, lit)

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")


def main():
    spark = build_spark("gold_kpi_quotidien")
    spark.sparkContext.setLogLevel("WARN")

    silver = (spark.read.format("hudi").load(SILVER_PATH)
              .withColumn("date", date_format(col("ts"), "yyyy-MM-dd")))

    measures = (silver.groupBy("date", "id_vehicule")
                .agg(count("*").alias("nombre_mesures"),
                     avg("temperature").alias("temperature_moyenne"),
                     smin("temperature").alias("temperature_min"),
                     smax("temperature").alias("temperature_max"),
                     ssum(col("hors_plage").cast("int")).alias("nombre_mesures_hors_plage"),
                     ssum(col("porte_ouverte").cast("int")).alias("nombre_ouvertures_portes"),
                     ssum((~col("groupe_froid_actif")).cast("int")).alias("mesures_grp_arret")))

    kpi = (measures
           .withColumn("duree_depassements_secondes", col("nombre_mesures_hors_plage") * lit(SAMPLING_SECONDS))
           .withColumn("taux_conformite", 100.0 * (1.0 - col("nombre_mesures_hors_plage") / col("nombre_mesures")))
           .withColumn("duree_arret_grp_secondes", col("mesures_grp_arret") * lit(SAMPLING_SECONDS))
           .drop("mesures_grp_arret"))

    try:
        incidents = (spark.read.format("hudi").load(INCIDENT_PATH)
                     .dropDuplicates(["incident_id"])
                     .withColumn("date", date_format(col("date_debut"), "yyyy-MM-dd")))
        incident_counts = (incidents.groupBy("date", "id_vehicule")
                           .agg(count("*").alias("nombre_incidents"),
                                ssum("duree_incident").alias("duree_totale_incidents_secondes")))
        kpi = kpi.join(incident_counts, ["date", "id_vehicule"], "left")
    except AnalysisException:
        print("[kpi] INFO: gold incidents table absent; first run has zero incidents")
        kpi = kpi.withColumn("nombre_incidents", lit(0))
        kpi = kpi.withColumn("duree_totale_incidents_secondes", lit(0))
    except Exception:
        import traceback
        traceback.print_exc()
        print("[kpi] ERROR: impossible de lire gold_incidents_trajet", file=sys.stderr)
        raise

    kpi = (kpi.fillna({"nombre_incidents": 0, "duree_totale_incidents_secondes": 0})
           .withColumn("updated_ts", col("date").cast("timestamp")))

    hudi = {
        "hoodie.table.name": "gold_kpi_quotidien",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "date,id_vehicule",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
        "hoodie.datasource.write.precombine.field": "updated_ts",
        "hoodie.datasource.write.partitionpath.field": "date",
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }
    kpi.write.format("hudi").options(**hudi).mode("append").save(KPI_PATH)

    result = spark.read.format("hudi").load(KPI_PATH)
    print("gold_kpi_quotidien lignes:", result.count())
    result.orderBy("date", "id_vehicule").show(30, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
