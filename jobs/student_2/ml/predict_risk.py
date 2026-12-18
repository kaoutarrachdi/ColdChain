"""Reload a saved v2 pipeline and produce next-day risk predictions."""
import os, sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, date_add, to_date
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
from pyspark.ml import PipelineModel

ROOT=str(Path(__file__).resolve().parents[1]); sys.path.insert(0,ROOT)
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from common.model_config import parse_saved_threshold
from ml.feature_engineering import build_daily_features, DEFAULT_FEATURES

S3_ENDPOINT=os.environ.get("S3_ENDPOINT","http://minio:9000")
S3_USER=os.environ.get("MINIO_ROOT_USER","minioadmin")
S3_PASS=os.environ.get("MINIO_ROOT_PASSWORD","minioadmin123")
MODEL=os.environ.get("MODEL_PATH","s3a://gold/models/risk_model_v2")
VERSION=os.environ.get("MODEL_VERSION","risk_model_v2")
THRESHOLD=float(os.environ.get("MODEL_THRESHOLD","0.5"))
SILVER="s3a://silver/silver_mesures/"; RISK="s3a://gold/gold_risque_panne/"

def main():
    spark=(SparkSession.builder.appName("coldchain_predict_v2")
      .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog")
      .config("spark.kryo.registrator","org.apache.spark.HoodieSparkKryoRegistrar")
      .config("spark.sql.session.timeZone","UTC")
      .config("spark.hadoop.fs.s3a.endpoint",S3_ENDPOINT).config("spark.hadoop.fs.s3a.access.key",S3_USER)
      .config("spark.hadoop.fs.s3a.secret.key",S3_PASS).config("spark.hadoop.fs.s3a.path.style.access","true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled","false")
      .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    model=PipelineModel.load(MODEL)
    threshold=THRESHOLD
    threshold_path=MODEL+"_threshold"
    try:
        threshold_row=spark.read.text(threshold_path).first()
        if threshold_row is not None:
            threshold=parse_saved_threshold(threshold_row.value,THRESHOLD)
            print("PREDICT_THRESHOLD_FROM_TRAINING",threshold)
        else:
            print("PREDICT_THRESHOLD_FALLBACK",threshold,"reason=artifact_empty")
    except Exception as exc:
        print("PREDICT_THRESHOLD_FALLBACK",threshold,"reason="+type(exc).__name__+": "+str(exc))
    silver=spark.read.format("hudi").load(SILVER)
    data=build_daily_features(silver).na.fill(0.0,subset=DEFAULT_FEATURES)
    pred=model.transform(data)
    score_udf=udf(lambda v: 0.0 if v is None else float(v[1]),DoubleType())
    if "probability" in pred.columns:
        pred=pred.withColumn("score_risque",score_udf(col("probability")))
    else:
        pred=pred.withColumn("score_risque",col("rawPrediction").cast("double"))
    pred=(pred.withColumn("classe_predite",when(col("score_risque")>=lit(threshold),lit(1)).otherwise(lit(0)))
      .withColumn("niveau_risque",when(col("score_risque")>=.75,"ELEVE").when(col("score_risque")>=.40,"MOYEN").otherwise("FAIBLE"))
      .withColumn("version_modele",lit(VERSION)).withColumn("date_prediction",date_add(to_date(col("feature_date")),1))
      .select("id_vehicule","date_prediction","score_risque","classe_predite","niveau_risque","version_modele"))
    hudi={"hoodie.table.name":"gold_risque_panne","hoodie.datasource.write.table.type":"COPY_ON_WRITE","hoodie.datasource.write.operation":"upsert","hoodie.datasource.write.recordkey.field":"id_vehicule,date_prediction","hoodie.datasource.write.keygenerator.class":"org.apache.hudi.keygen.ComplexKeyGenerator","hoodie.datasource.write.precombine.field":"date_prediction","hoodie.datasource.write.partitionpath.field":"date_prediction","hoodie.datasource.write.hive_style_partitioning":"true"}
    pred.write.format("hudi").options(**hudi).mode("append").save(RISK)
    print("PREDICT_MODEL",MODEL,"ROWS",spark.read.format("hudi").load(RISK).count())
    spark.stop()

if __name__=="__main__": main()
