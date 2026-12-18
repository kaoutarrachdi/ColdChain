"""Train/evaluate a leakage-safe Spark MLlib RandomForest pipeline.

Temporal split: first five dates train, final two dates test.
Features exclude id_vehicule. Saves the complete PipelineModel to MinIO.
"""

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType

ROOT = str(Path(__file__).resolve().parents[1])
sys.path.insert(0, ROOT)
from ml.feature_engineering import build_daily_features
from ml.label_generation import generate_labels

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
SILVER_PATH = "s3a://silver/silver_mesures/"
INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"
MODEL_PATH = "s3a://gold/models/risk_random_forest_v1"
RISK_PATH = "s3a://gold/gold_risque_panne/"

FEATURES = ["temperature_moyenne", "temperature_std", "pente_derive",
            "taux_ouverture_portes", "ratio_arret_grp", "anciennete_systeme"]


def build_spark():
    return (SparkSession.builder.appName("student2_risk_ml")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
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

    silver = spark.read.format("hudi").load(SILVER_PATH)
    incidents = spark.read.format("hudi").load(INCIDENT_PATH).dropDuplicates(["incident_id"])

    features = build_daily_features(silver)
    labels = generate_labels(silver, incidents)
    dataset = features.join(labels, ["id_vehicule", "feature_date"], "inner").na.drop(subset=FEATURES)

    # Les features du jour D prédisent une panne du jour D+1.
    train = dataset.filter(col("feature_date") <= "2026-11-05")
    test = dataset.filter(col("feature_date") >= "2026-11-06")

    assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=False)
    rf = RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=100,
                                maxDepth=8, seed=42, featureSubsetStrategy="sqrt")
    pipeline = Pipeline(stages=[assembler, scaler, rf])

    model = pipeline.fit(train)
    model.write().overwrite().save(MODEL_PATH)

    predictions = model.transform(test)
    evaluator_acc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
    evaluator_prec = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="weightedPrecision")
    evaluator_rec = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="weightedRecall")
    evaluator_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")

    metrics = {
        "accuracy": evaluator_acc.evaluate(predictions),
        "precision": evaluator_prec.evaluate(predictions),
        "recall": evaluator_rec.evaluate(predictions),
        "auc": evaluator_auc.evaluate(predictions),
    }
    print("METRICS", metrics)

    probability_positive = udf(lambda vector: float(vector[1]) if vector is not None and len(vector) > 1 else 0.0, DoubleType())

    from pyspark.sql.functions import lit, when, date_add, to_date
    risk = (predictions
            .withColumn("score_risque", probability_positive(col("probability")))
            .withColumn("classe_predite", col("prediction").cast("int"))
            .withColumn("niveau_risque",
                        when(col("score_risque") >= 0.75, "ELEVE")
                        .when(col("score_risque") >= 0.40, "MOYEN")
                        .otherwise("FAIBLE"))
            .withColumn("version_modele", lit("risk_random_forest_v1"))
            .withColumn("date_prediction", date_add(to_date(col("feature_date")), 1))
            .withColumn("updated_ts", col("feature_date").cast("timestamp"))
            .select("id_vehicule", "date_prediction",
                    "score_risque", "classe_predite", "niveau_risque", "version_modele", "updated_ts"))

    hudi = {
        "hoodie.table.name": "gold_risque_panne",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "id_vehicule,date_prediction",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
        "hoodie.datasource.write.precombine.field": "updated_ts",
        "hoodie.datasource.write.partitionpath.field": "date_prediction",
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }
    risk.write.format("hudi").options(**hudi).mode("append").save(RISK_PATH)

    print("gold_risque_panne lignes:", spark.read.format("hudi").load(RISK_PATH).count())
    spark.stop()


if __name__ == "__main__":
    main()
