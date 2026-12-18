"""Generation of the ML target with a strict D -> D+1 temporal relation.

Target definition:
- label = 1 only if an observed, streaming-detected `arret_grp` incident
  begins on date D+1 for the same vehicle.
- `porte_ouverte` and `temperature_hors_plage` are symptoms/operating events,
  not failures and are therefore never merged into the target.

No incident of D+1 is used in the features; only the silver vehicle-day D is
used to create the feature row.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, date_format, lit, date_add, to_date


def generate_labels(silver: DataFrame, incidents: DataFrame) -> DataFrame:
    vehicle_days = (
        silver.withColumn("feature_date", date_format(col("ts"), "yyyy-MM-dd"))
        .select("id_vehicule", "feature_date")
        .distinct()
    )

    positive = (
        incidents.filter(col("type_incident") == "arret_grp")
        .filter(col("date_debut").isNotNull())
        .filter(col("id_vehicule").isNotNull())
        .withColumn("incident_date", to_date(col("date_debut")))
        .withColumn("feature_date", date_format(date_add(col("incident_date"), -1), "yyyy-MM-dd"))
        .select("id_vehicule", "feature_date")
        .distinct()
        .withColumn("label", lit(1))
    )

    # Left join keeps real vehicle-days: missing positive match means label 0.
    return (
        vehicle_days.join(positive, ["id_vehicule", "feature_date"], "left")
        .fillna({"label": 0})
        .withColumn("label", col("label").cast("int"))
        .dropDuplicates(["id_vehicule", "feature_date"])
    )


def chronological_split_dates(dates):
    """Return train, validation, test date lists; raises on insufficient dates."""
    dates = sorted(set(dates))
    if len(dates) < 3:
        raise RuntimeError("Moins de 3 dates: train/validation/test chronologiques impossibles")
    n_train = max(1, int(len(dates) * 0.60))
    n_val = max(1, int(len(dates) * 0.20))
    train = dates[:n_train]
    val = dates[n_train:n_train + n_val]
    test = dates[n_train + n_val:] or [dates[-1]]
    return train, val, test


def assert_split_classes(rows, train_dates, val_dates, test_dates):
    """rows may be (date,label) pairs; each split needs at least 2 rows/class."""
    for name, dates in (("train", train_dates), ("validation", val_dates), ("test", test_dates)):
        labels = [label for date, label in rows if date in dates]
        counts = {0: labels.count(0), 1: labels.count(1)}
        if counts[0] < 2 or counts[1] < 2:
            raise RuntimeError(
                f"SPLIT_CLASS_GUARD {name}: au moins 2 exemples positifs et 2 négatifs requis (comptages 0={counts[0]}, 1={counts[1]})"
            )
