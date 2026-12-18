"""Rigorous temporal MLlib comparison and optional save of the winning model."""
import os, sys, json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, date_add, to_date
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import (RandomForestClassifier, GBTClassifier,
    LogisticRegression, DecisionTreeClassifier, LinearSVC)
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

ROOT = str(Path(__file__).resolve().parents[1]); sys.path.insert(0, ROOT)
from ml.feature_engineering import build_daily_features, DEFAULT_FEATURES
from ml.label_generation import generate_labels

S3_ENDPOINT=os.environ.get("S3_ENDPOINT","http://minio:9000")
S3_USER=os.environ.get("MINIO_ROOT_USER","minioadmin")
S3_PASS=os.environ.get("MINIO_ROOT_PASSWORD","minioadmin123")
SILVER="s3a://silver/silver_mesures/"; INCIDENTS="s3a://gold/gold_incidents_trajet/"
NEW_MODEL="s3a://gold/models/risk_model_v2"; RISK="s3a://gold/gold_risque_panne/"
VERSION="risk_model_v2"; SEED=42

def spark_session():
    return (SparkSession.builder.appName("coldchain_ml_v2")
      .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
      .config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog")
      .config("spark.kryo.registrator","org.apache.spark.HoodieSparkKryoRegistrar")
      .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
      .config("spark.hadoop.fs.s3a.endpoint",S3_ENDPOINT).config("spark.hadoop.fs.s3a.access.key",S3_USER)
      .config("spark.hadoop.fs.s3a.secret.key",S3_PASS).config("spark.hadoop.fs.s3a.path.style.access","true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled","false")
      .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem").getOrCreate())

def probability_udf():
    def f(v): return 0.0 if v is None else float(v[1])
    return udf(f,DoubleType())

def metrics(pred):
    rows=pred.groupBy("label","prediction").count().collect()
    c={(int(r.label),int(r.prediction)):int(r.count) for r in rows}
    tn=c.get((0,0),0); fp=c.get((0,1),0); fn=c.get((1,0),0); tp=c.get((1,1),0)
    def ratio(a,b): return float(a/b) if b else 0.0
    acc=MulticlassClassificationEvaluator(labelCol="label",predictionCol="prediction",metricName="accuracy").evaluate(pred)
    roc=BinaryClassificationEvaluator(labelCol="label",rawPredictionCol="rawPrediction",metricName="areaUnderROC").evaluate(pred)
    pr=BinaryClassificationEvaluator(labelCol="label",rawPredictionCol="rawPrediction",metricName="areaUnderPR").evaluate(pred)
    cp0p=ratio(tn,tn+fn); cp0r=ratio(tn,tn+fp); cp1p=ratio(tp,tp+fp); cp1r=ratio(tp,tp+fn)
    return {"accuracy":acc,"auc_roc":roc,"auc_pr":pr,"confusion_matrix":[[tn,fp],[fn,tp]],
      "class_0":{"precision":cp0p,"recall":cp0r,"f1":ratio(2*tn,2*tn+fp+fn)},
      "class_1":{"precision":cp1p,"recall":cp1r,"f1":ratio(2*tp,2*tp+fp+fn)},"tp":tp,"fp":fp,"tn":tn,"fn":fn}

def threshold_search(pred,score_col="score_risque"):
    rows=pred.select(col("label").cast("int").alias("label"),col(score_col).alias("score")).collect()
    best=None
    for i in range(1,100):
        th=i/100.; tp=fp=tn=fn=0
        for r in rows:
            p=1 if r.score>=th else 0
            if r.label==1 and p==1: tp+=1
            elif r.label==0 and p==1: fp+=1
            elif r.label==0 and p==0: tn+=1
            else: fn+=1
        precision=tp/(tp+fp) if tp+fp else 0; recall=tp/(tp+fn) if tp+fn else 0
        f1=2*precision*recall/(precision+recall) if precision+recall else 0
        if best is None or f1>best["f1"] or (f1==best["f1"] and recall>best["recall"]):
            best={"threshold":th,"precision":precision,"recall":recall,"f1":f1}
    return best

def temporal_splits(df):
    dates=[r.feature_date for r in df.select("feature_date").distinct().orderBy("feature_date").collect()]
    if len(dates)<3: raise RuntimeError("Le jeu contient moins de 3 dates distinctes")
    a=max(1,int(len(dates)*.60)); b=max(a+1,int(len(dates)*.80))
    if b>=len(dates): b=len(dates)-1
    td,vd,ted=dates[:a],dates[a:b],dates[b:] 
    if not ted: ted=[dates[-1]]; vd=dates[a:-1]
    train=df.filter(col("feature_date").isin(td)); val=df.filter(col("feature_date").isin(vd)); test=df.filter(col("feature_date").isin(ted))
    return train,val,test,td,vd,ted

def main():
    spark=spark_session(); spark.sparkContext.setLogLevel("WARN")
    silver=spark.read.format("hudi").load(SILVER)
    incidents=spark.read.format("hudi").load(INCIDENTS).dropDuplicates(["incident_id"])
    df=build_daily_features(silver).join(generate_labels(silver,incidents),["id_vehicule","feature_date"],"inner")
    df=df.na.fill(0.0,subset=DEFAULT_FEATURES)
    train,val,test,td,vd,ted=temporal_splits(df)
    print("DATA_AUDIT rows",df.count(),"vehicles",df.select("id_vehicule").distinct().count())
    print("DATA_AUDIT train",train.count(),"validation",val.count(),"test",test.count())
    print("DATA_AUDIT train_labels",train.groupBy("label").count().orderBy("label").collect())
    print("DATA_AUDIT test_labels",test.groupBy("label").count().orderBy("label").collect())
    print("TEMPORAL_SPLIT",td,vd,ted)

    neg=train.filter(col("label")==0).count(); pos=train.filter(col("label")==1).count()
    weight=(neg/pos) if pos else 1.0
    train_weighted=train.withColumn("class_weight",when(col("label")==1,lit(weight)).otherwise(lit(1.0)))
    asm=VectorAssembler(inputCols=DEFAULT_FEATURES,outputCol="raw_features",handleInvalid="keep")
    scaler=StandardScaler(inputCol="raw_features",outputCol="features",withStd=True,withMean=False)
    candidates={
      "random_forest":RandomForestClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",numTrees=100,maxDepth=8,minInstancesPerNode=2,seed=SEED,featureSubsetStrategy="sqrt"),
      "gbt":GBTClassifier(labelCol="label",featuresCol="features",maxIter=50,maxDepth=5,stepSize=.1,seed=SEED),
      "logistic_regression":LogisticRegression(labelCol="label",featuresCol="features",weightCol="class_weight",maxIter=100,regParam=.01,elasticNetParam=0.0),
      "decision_tree":DecisionTreeClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",maxDepth=8,minInstancesPerNode=2,seed=SEED),
      "linear_svc":LinearSVC(labelCol="label",featuresCol="features",weightCol="class_weight",maxIter=100,regParam=.01)
    }
    results=[]; best=None
    for name,clf in candidates.items():
        print("TRAINING",name)
        model=Pipeline(stages=[asm,scaler,clf]).fit(train_weighted)
        vp=model.transform(val)
        if name=="linear_svc":
            vp=vp.withColumn("score_risque",col("rawPrediction").cast("double"))
            b=vp.selectExpr("min(score_risque)","max(score_risque)").first(); lo=float(b[0]); hi=float(b[1])
            vp=vp.withColumn("score_risque",when(hi==lo,lit(.5)).otherwise((col("score_risque")-lit(lo))/lit(hi-lo)))
        else:
            vp=vp.withColumn("score_risque",probability_udf()(col("probability")))
        tuned=threshold_search(vp); vp=vp.withColumn("prediction",when(col("score_risque")>=tuned["threshold"],lit(1.0)).otherwise(lit(0.0)))
        m=metrics(vp); m.update({"model":name,"threshold":tuned["threshold"],"validation_precision":tuned["precision"],"validation_recall":tuned["recall"],"validation_f1":tuned["f1"]})
        print("CANDIDATE",json.dumps(m,sort_keys=True)); results.append((m,model,name))
    best=max(results,key=lambda x:(x[0]["auc_pr"],x[0]["validation_f1"],x[0]["validation_recall"]))
    bm,bmodel,bname=best[0],best[1],best[2]; threshold=bm["threshold"]
    tp=bmodel.transform(test)
    if bname=="linear_svc":
        tp=tp.withColumn("score_risque",col("rawPrediction").cast("double"))
        vb=bmodel.transform(val).withColumn("score_risque",col("rawPrediction").cast("double")).selectExpr("min(score_risque)","max(score_risque)").first()
        lo=float(vb[0]); hi=float(vb[1]); tp=tp.withColumn("score_risque",when(hi==lo,lit(.5)).otherwise((col("score_risque")-lit(lo))/lit(hi-lo)))
    else:
        tp=tp.withColumn("score_risque",probability_udf()(col("probability")))
    tp=tp.withColumn("prediction",when(col("score_risque")>=threshold,lit(1.0)).otherwise(lit(0.0)))
    tm=metrics(tp); tm.update({"model":bname,"threshold":threshold})
    print("BEST_MODEL",bname); print("TEST_METRICS",json.dumps(tm,sort_keys=True))
    old={"accuracy":.75,"precision":.875,"recall":.75,"auc_roc":.8333}
    better=tm["accuracy"]>=old["accuracy"] and tm["class_1"]["precision"]>=old["precision"] and tm["class_1"]["recall"]>=old["recall"] and tm["auc_roc"]>=old["auc_roc"]
    print("MODEL_SAVE_DECISION",better)
    if better:
        bmodel.write().overwrite().save(NEW_MODEL)
        reloaded=PipelineModel.load(NEW_MODEL)
        rp=reloaded.transform(test)
        if bname=="linear_svc": rp=rp.withColumn("score_risque",col("rawPrediction").cast("double"))
        else: rp=rp.withColumn("score_risque",probability_udf()(col("probability")))
        rp=rp.withColumn("prediction",when(col("score_risque")>=threshold,lit(1.0)).otherwise(lit(0.0)))
        rm=metrics(rp); print("RELOAD_METRICS",json.dumps(rm,sort_keys=True))
        risk=(rp.withColumn("classe_predite",col("prediction").cast("int"))
          .withColumn("niveau_risque",when(col("score_risque")>=.75,"ELEVE").when(col("score_risque")>=.40,"MOYEN").otherwise("FAIBLE"))
          .withColumn("version_modele",lit(VERSION)).withColumn("date_prediction",date_add(to_date(col("feature_date")),1))
          .withColumn("updated_ts",col("feature_date").cast("timestamp"))
          .select("id_vehicule","date_prediction","score_risque","classe_predite","niveau_risque","version_modele","updated_ts"))
        hudi={"hoodie.table.name":"gold_risque_panne","hoodie.datasource.write.table.type":"COPY_ON_WRITE","hoodie.datasource.write.operation":"upsert","hoodie.datasource.write.recordkey.field":"id_vehicule,date_prediction","hoodie.datasource.write.keygenerator.class":"org.apache.hudi.keygen.ComplexKeyGenerator","hoodie.datasource.write.precombine.field":"updated_ts","hoodie.datasource.write.partitionpath.field":"date_prediction","hoodie.datasource.write.hive_style_partitioning":"true"}
        risk.write.format("hudi").options(**hudi).mode("append").save(RISK)
    report={"version":VERSION,"features_exclude_id_vehicule":True,"splits":{"train":td,"validation":vd,"test":ted},"comparison":[x[0] for x in results],"test":tm,"saved_model_path":NEW_MODEL if better else None,"old_model_preserved":"risk_random_forest_v1","model_save_decision":better}
    print("VALIDATION_REPORT",json.dumps(report,sort_keys=True)); spark.stop()

if __name__=="__main__": main()
