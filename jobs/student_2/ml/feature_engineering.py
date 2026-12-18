"""Leakage-safe daily feature engineering for the failure prediction model.

All columns describe vehicle D or earlier.  No incident or measurement from D+1
is read when these features are built.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    col, date_format, avg, stddev_samp, min as smin, max as smax,
    covar_samp, var_samp, unix_timestamp, when, sum as ssum,
    count, to_date, dayofweek, hour, lag, lit, coalesce, date_add,
)
import os


SAMPLING_SECONDS = float(os.environ.get("SAMPLING_SECONDS", "30"))


def build_daily_features(silver: DataFrame) -> DataFrame:
    vehicle_ts = Window.partitionBy("id_vehicule").orderBy("ts")
    with_day = (
        silver
        .withColumn("feature_date", date_format(col("ts"), "yyyy-MM-dd"))
        .withColumn("feature_date_ts", to_date(col("ts")))
        .withColumn("ts_epoch", unix_timestamp(col("ts")))
        .withColumn("previous_ts_epoch", lag("ts_epoch").over(vehicle_ts))
        .withColumn("ts_gap", when(col("previous_ts_epoch").isNull(), lit(SAMPLING_SECONDS)).otherwise(col("ts_epoch") - col("previous_ts_epoch")))
        .withColumn("ts_gap", when((col("ts_gap") > lit(SAMPLING_SECONDS * 10)) | (col("ts_gap") <= 0), lit(SAMPLING_SECONDS)).otherwise(col("ts_gap")))
        .withColumn("door_open", col("porte_ouverte").cast("double"))
        .withColumn("grp_stopped", (~col("groupe_froid_actif")).cast("double"))
        .withColumn("out_of_range", col("hors_plage").cast("double"))
    )

    base = (
        with_day.groupBy("id_vehicule", "feature_date", "feature_date_ts")
        .agg(
            avg("temperature").alias("temperature_moyenne"),
            smin("temperature").alias("temperature_min"),
            smax("temperature").alias("temperature_max"),
            stddev_samp("temperature").alias("temperature_std"),
            avg("door_open").alias("taux_ouverture_portes"),
            ssum("door_open").alias("mesures_porte_ouverte"),
            avg("grp_stopped").alias("ratio_arret_grp"),
            ssum("grp_stopped").alias("mesures_grp_arret"),
            avg("out_of_range").alias("ratio_hors_plage"),
            avg("ts_gap").alias("sampling_seconds_real"),
            smax("anciennete_jours").alias("anciennete_systeme"),
            count(lit(1)).alias("nombre_mesures"),
            covar_samp("ts_epoch", "temperature").alias("covar_ts_temp"),
            var_samp("ts_epoch").alias("var_ts"),
            avg(when(col("type_produit") == "frais", 1.0).otherwise(0.0)).alias("ratio_produit_frais"),
        )
        .withColumn("temperature_amplitude", col("temperature_max") - col("temperature_min"))
        .withColumn("temperature_std", when(col("temperature_std").isNull(), 0.0).otherwise(col("temperature_std")))
        .withColumn("pente_derive", when(col("var_ts") == 0, 0.0).otherwise(col("covar_ts_temp") / col("var_ts")))
        .withColumn("frequence_porte", col("mesures_porte_ouverte") / col("nombre_mesures"))
        .withColumn("frequence_hors_plage", col("ratio_hors_plage") * col("nombre_mesures"))
        .withColumn("duree_porte_ouverte_estimee_secondes", col("mesures_porte_ouverte") * coalesce(col("sampling_seconds_real"), lit(SAMPLING_SECONDS)))
        .withColumn("duree_arret_grp_estimee_secondes", col("mesures_grp_arret") * coalesce(col("sampling_seconds_real"), lit(SAMPLING_SECONDS)))
        .withColumn("duree_hors_plage_estimee_secondes", col("ratio_hors_plage") * col("nombre_mesures") * coalesce(col("sampling_seconds_real"), lit(SAMPLING_SECONDS)))
        .withColumn("jour_semaine", dayofweek(col("feature_date_ts")).cast("double"))
        .drop("covar_ts_temp", "var_ts")
        .fillna({
            "temperature_moyenne": 0.0,
            "temperature_min": 0.0,
            "temperature_max": 0.0,
            "temperature_std": 0.0,
            "temperature_amplitude": 0.0,
            "pente_derive": 0.0,
            "taux_ouverture_portes": 0.0,
            "mesures_porte_ouverte": 0.0,
            "frequence_porte": 0.0,
            "ratio_arret_grp": 0.0,
            "mesures_grp_arret": 0.0,
            "ratio_hors_plage": 0.0,
            "ratio_produit_frais": 0.0,
        })
    )

    # Rolling history is backward-looking only: lag 1/2/3 describe D-1/D-2/D-3.
    vehicle_order = Window.partitionBy("id_vehicule").orderBy("feature_date_ts")
    rolling_cols = [
        "temperature_moyenne", "temperature_std", "temperature_amplitude",
        "pente_derive", "taux_ouverture_portes", "ratio_arret_grp",
        "ratio_hors_plage", "anciennete_systeme",
    ]
    result = base
    for lag_n in (1, 2, 3):
        lagged_date = lag(col("feature_date_ts"), lag_n).over(vehicle_order)
        result = result.withColumn("__lag_date", lagged_date)
        for c in rolling_cols:
            lagged_value = lag(col(c), lag_n).over(vehicle_order)
            result = result.withColumn(
                f"{c}_lag{lag_n}",
                when(col("__lag_date") == date_add(col("feature_date_ts"), -lag_n), lagged_value).otherwise(lit(None).cast("double")),
            )
        result = result.drop("__lag_date")

    lag_cols = [f"{c}_lag{lag_n}" for lag_n in (1, 2, 3) for c in rolling_cols]
    result = result.fillna({c: 0.0 for c in lag_cols})

    # Explicit backward trend, all values derived before D+1.
    result = result.withColumn(
        "temperature_tendance_3j",
        col("temperature_moyenne_lag1") - col("temperature_moyenne_lag3"),
    ).withColumn(
        "historique_arret_grp_3j",
        col("ratio_arret_grp_lag1") + col("ratio_arret_grp_lag2") + col("ratio_arret_grp_lag3"),
    ).withColumn(
        "historique_porte_3j",
        col("taux_ouverture_portes_lag1") + col("taux_ouverture_portes_lag2") + col("taux_ouverture_portes_lag3"),
    )

    return result


DEFAULT_FEATURES = [
    "temperature_moyenne", "temperature_min", "temperature_max",
    "temperature_std", "temperature_amplitude", "pente_derive",
    "taux_ouverture_portes", "mesures_porte_ouverte", "frequence_porte",
    "duree_porte_ouverte_estimee_secondes",
    "ratio_arret_grp", "mesures_grp_arret", "duree_arret_grp_estimee_secondes",
    "frequence_hors_plage", "duree_hors_plage_estimee_secondes", "ratio_hors_plage",
    "anciennete_systeme", "nombre_mesures", "ratio_produit_frais", "jour_semaine",
    "temperature_moyenne_lag1", "temperature_moyenne_lag2", "temperature_moyenne_lag3",
    "temperature_std_lag1", "temperature_std_lag2", "temperature_std_lag3",
    "pente_derive_lag1", "pente_derive_lag2", "pente_derive_lag3",
    "ratio_arret_grp_lag1", "ratio_arret_grp_lag2", "ratio_arret_grp_lag3",
    "taux_ouverture_portes_lag1", "taux_ouverture_portes_lag2", "taux_ouverture_portes_lag3",
    "ratio_hors_plage_lag1", "ratio_hors_plage_lag2", "ratio_hors_plage_lag3",
    "temperature_tendance_3j", "historique_arret_grp_3j", "historique_porte_3j",
]
