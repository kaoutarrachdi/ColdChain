"""Agrégations glissantes pour la détection des incidents.

Les fenêtres utilisent le temps événement (`ts`) et non le temps d'ingestion.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, window


def temperature_sliding(df: DataFrame, window_duration: str = "10 minutes",
                        slide_duration: str = "2 minutes"):
    """Calcule une moyenne/glissement temporel par véhicule."""
    return (df.withWatermark("ts", "10 minutes")
              .groupBy("id_vehicule", window(col("ts"), window_duration, slide_duration))
              .agg({"temperature": "avg", "msg_id": "count"})
              .withColumnRenamed("avg(temperature)", "temperature_moyenne")
              .withColumnRenamed("count(msg_id)", "nombre_mesures")
              .select("id_vehicule", "window.start", "window.end",
                      "temperature_moyenne", "nombre_mesures"))
