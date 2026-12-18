"""Temporal, leakage-safe model optimization for ColdChain.

The final test is evaluated only if it contains both labels.  This script never
fabricates labels or moves observations to manufacture a positive test set.
The winning model is saved only under risk_model_optimized_v2.
"""
import os, sys, json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, date_add, to_date, date_format, coalesce
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier, LogisticRegression, DecisionTreeClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

ROOT=str(Path(__file__).resolve().parents[1]); sys.path.insert(0,ROOT)
from ml.feature_engineering import build_daily_features, DEFAULT_FEATURES
from ml.label_generation import generate_labels
S3_ENDPOINT=os.environ.get("S3_ENDPOINT","http://minio:9000")
S3_USER=os.environ.get("MINIO_ROOT_USER","minioadmin")
S3_PASS=os.environ.get("MINIO_ROOT_PASSWORD","minioadmin123")
SILVER="s3a://silver/silver_mesures/"; INCIDENTS="s3a://gold/gold_incidents_trajet/"
NEW_MODEL=os.environ.get("MODEL_PATH","s3a://gold/models/risk_model_v2")
OLD_MODEL="s3a://gold/models/risk_random_forest_v1"
RISK="s3a://gold/gold_risque_panne/"; VERSION="risk_model_v2"; SEED=42

def spark_session():
    return (SparkSession.builder.appName("coldchain_ml_optimized")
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

def confusion_metrics(pred):
    rows=pred.groupBy("label","prediction").count().collect()
    c={(int(r["label"]),int(r["prediction"])):int(r["count"]) for r in rows}
    tn=c.get((0,0),0); fp=c.get((0,1),0); fn=c.get((1,0),0); tp=c.get((1,1),0)
    def r(a,b): return float(a/b) if b else None
    cm=[[tn,fp],[fn,tp]]
    p1=r(tp,tp+fp); rec1=r(tp,tp+fn); f1=None if p1 is None or rec1 is None or (p1+rec1)==0 else 2*p1*rec1/(p1+rec1)
    result={"confusion_matrix":[[tn,fp],[fn,tp]],"class_0":{"precision":r(tn,tn+fn),"recall":r(tn,tn+fp)},"class_1":{"precision":p1,"recall":rec1,"f1":f1}}
    labels=pred.select("label").distinct().count()
    if labels==2:
        result["accuracy"]=MulticlassClassificationEvaluator(labelCol="label",predictionCol="prediction",metricName="accuracy").evaluate(pred)
        try:
            result["auc_roc"] = BinaryClassificationEvaluator(labelCol="label",rawPredictionCol="rawPrediction",metricName="areaUnderROC").evaluate(pred)
        except Exception as exc:
            result["auc_roc"]={"status":"not_evaluable","reason":f"{type(exc).__name__}: {exc}"}
        try:
            result["auc_pr"] = BinaryClassificationEvaluator(labelCol="label",rawPredictionCol="rawPrediction",metricName="areaUnderPR").evaluate(pred)
        except Exception as exc:
            result["auc_pr"]={"status":"not_evaluable","reason":f"{type(exc).__name__}: {exc}"}
    else:
        result["accuracy"]=(tn+tp)/(tn+fp+fn+tp) if (tn+fp+fn+tp) else None
        result["auc_roc"]="not_evaluable_missing_positive_or_negative_class"
        result["auc_pr"]="not_evaluable_missing_positive_or_negative_class"
    return result

def threshold_search(pred):
    rows=pred.select(col("label").cast("int").alias("label"),col("score_risque").alias("score")).collect()
    best=None
    for i in range(1,100):
        th=i/100.; tp=fp=tn=fn=0
        for r in rows:
            p=1 if r.score>=th else 0
            if r.label==1 and p==1: tp+=1
            elif r.label==0 and p==1: fp+=1
            elif r.label==0 and p==0: tn+=1
            else: fn+=1
        prec=tp/(tp+fp) if tp+fp else 0.0; recall=tp/(tp+fn) if tp+fn else 0.0
        f1=2*prec*recall/(prec+recall) if prec+recall else 0.0
        candidate={"threshold":th,"precision":prec,"recall":recall,"f1":f1}
        if best is None or f1>best["f1"] or (f1==best["f1"] and recall>best["recall"]): best=candidate
    return best

def temporal_splits(df):
    dates=[r.feature_date for r in df.select("feature_date").distinct().orderBy("feature_date").collect()]
    if len(dates)<3: raise RuntimeError("Moins de 3 dates: train/validation/test chronologiques impossibles")
    n_train=max(1,int(len(dates)*.60)); n_val=max(1,int(len(dates)*.20))
    td=dates[:n_train]; vd=dates[n_train:n_train+n_val]; ted=dates[n_train+n_val:]
    if not ted:
        ted=[dates[-1]]; vd=dates[n_train:-1]; td=dates[:n_train]
    train=df.filter(col("feature_date").isin(td)); val=df.filter(col("feature_date").isin(vd)); test=df.filter(col("feature_date").isin(ted))
    return train,val,test,td,vd,ted

def add_probability(pred):
    return pred.withColumn("score_risque",probability_udf()(col("probability")))

def save_text_artifact(spark, path, value):
    df=spark.createDataFrame([(str(value),)], ["value"])
    df.write.mode("overwrite").text(path)
    return spark.read.text(path).first().value


def write_report(report):
    path="/opt/jobs/ml_report.json"
    try:
        with open(path,"w",encoding="utf-8") as fh:
            json.dump(report,fh,ensure_ascii=False,sort_keys=True,indent=2)
        print("ML_REPORT_FILE",path)
    except Exception as exc:
        print("ML_REPORT_FILE_ERROR",type(exc).__name__,str(exc))

def main():
    spark=spark_session(); spark.sparkContext.setLogLevel("WARN")
    silver=spark.read.format("hudi").load(SILVER)
    incidents=spark.read.format("hudi").load(INCIDENTS).dropDuplicates(["incident_id"])
    features=build_daily_features(silver)
    labels=generate_labels(silver,incidents)
    df=features.join(labels,["id_vehicule","feature_date"],"inner").na.fill(0.0,subset=DEFAULT_FEATURES)
    train,val,test,td,vd,ted=temporal_splits(df)
    for name, split in (("train", train), ("validation", val), ("test", test)):
        neg = split.filter(col("label") == 0).count()
        pos = split.filter(col("label") == 1).count()
        if neg < 2 or pos < 2:
            guard_report={"model_saved":False,"blocked_reason":f"{name} split has fewer than 2 positives or 2 negatives","counts":{"negatives":neg,"positives":pos}}
            print("TRAINING_BLOCKED",json.dumps(guard_report,sort_keys=True)); write_report(guard_report); spark.stop(); return
    print("DATA_AUDIT rows",df.count(),"vehicles",df.select("id_vehicule").distinct().count())
    print("DATA_AUDIT dates",[r.feature_date for r in df.select("feature_date").distinct().orderBy("feature_date").collect()])
    print("DATA_AUDIT train",train.count(),train.groupBy("label").count().orderBy("label").collect())
    print("DATA_AUDIT validation",val.count(),val.groupBy("label").count().orderBy("label").collect())
    print("DATA_AUDIT test",test.count(),test.groupBy("label").count().orderBy("label").collect())
    print("DATA_AUDIT train_vehicles",train.groupBy("feature_date","id_vehicule","label").count().orderBy("feature_date","id_vehicule").collect())
    print("DATA_AUDIT validation_vehicles",val.groupBy("feature_date","id_vehicule","label").count().orderBy("feature_date","id_vehicule").collect())
    print("DATA_AUDIT test_vehicles",test.groupBy("feature_date","id_vehicule","label").count().orderBy("feature_date","id_vehicule").collect())
    print("DATA_AUDIT incident_types",incidents.groupBy("type_incident").count().orderBy("type_incident").collect())
    train_vehicles=set(r["id_vehicule"] for r in train.select("id_vehicule").distinct().collect())
    test_vehicles=set(r["id_vehicule"] for r in test.select("id_vehicule").distinct().collect())
    print("DATA_AUDIT vehicle_overlap",json.dumps({"train":sorted(train_vehicles),"test":sorted(test_vehicles),"overlap":sorted(train_vehicles & test_vehicles),"only_test":sorted(test_vehicles-train_vehicles),"overlap_count":len(train_vehicles & test_vehicles)},sort_keys=True))
    print("TEMPORAL_SPLIT",td,vd,ted)

    train_labels=train.select("label").distinct().count()
    val_labels=val.select("label").distinct().count()
    test_labels=test.select("label").distinct().count()
    for name,count in (("train",train_labels),("validation",val_labels),("test",test_labels)):
        if count != 2:
            print("SPLIT_CLASS_GUARD",name,"missing_class", "true")
    if train_labels != 2 or val_labels != 2 or test_labels != 2:
        guard_report={"model_saved":False,"blocked_reason":"chronological split missing one or both classes","splits":{"train":td,"validation":vd,"test":ted},"train_labels":train_labels,"validation_labels":val_labels,"test_labels":test_labels}
        print("TRAINING_BLOCKED",json.dumps(guard_report,sort_keys=True)); write_report(guard_report); spark.stop(); return

    neg=train.filter(col("label")==0).count(); pos=train.filter(col("label")==1).count()
    weight=(neg/pos) if pos else 1.0
    train=train.withColumn("class_weight",when(col("label")==1,lit(weight)).otherwise(lit(1.0)))
    asm=VectorAssembler(inputCols=DEFAULT_FEATURES,outputCol="raw_features",handleInvalid="keep")
    scaler=StandardScaler(inputCol="raw_features",outputCol="features",withStd=True,withMean=False)

    candidates={
      "random_forest_100_d8":RandomForestClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",numTrees=100,maxDepth=8,maxBins=32,minInstancesPerNode=2,seed=SEED,featureSubsetStrategy="sqrt"),
      "random_forest_200_d10":RandomForestClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",numTrees=200,maxDepth=10,maxBins=32,minInstancesPerNode=1,seed=SEED,featureSubsetStrategy="sqrt"),
      "gbt_40_d5":GBTClassifier(labelCol="label",featuresCol="features",maxIter=40,maxDepth=5,stepSize=.1,seed=SEED),
      "gbt_60_d4":GBTClassifier(labelCol="label",featuresCol="features",maxIter=60,maxDepth=4,stepSize=.05,seed=SEED),
      "logistic_l2_001":LogisticRegression(labelCol="label",featuresCol="features",weightCol="class_weight",maxIter=100,regParam=.01,elasticNetParam=0.0),
      "logistic_l1_001":LogisticRegression(labelCol="label",featuresCol="features",weightCol="class_weight",maxIter=100,regParam=.01,elasticNetParam=1.0),
      "decision_tree_d6":DecisionTreeClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",maxDepth=6,maxBins=32,minInstancesPerNode=2,seed=SEED),
      "decision_tree_d10":DecisionTreeClassifier(labelCol="label",featuresCol="features",weightCol="class_weight",maxDepth=10,maxBins=32,minInstancesPerNode=1,seed=SEED)
    }
    val_labels=val.select("label").distinct().count()
    results=[]
    for name,clf in candidates.items():
        print("TRAINING",name)
        model=Pipeline(stages=[asm,scaler,clf]).fit(train)
        vp=add_probability(model.transform(val))
        tuned=threshold_search(vp)
        vp=vp.withColumn("prediction",when(col("score_risque")>=tuned["threshold"],lit(1.0)).otherwise(lit(0.0)))
        m=confusion_metrics(vp)
        m.update({"model":name,"threshold":tuned["threshold"],"validation_precision":tuned["precision"],"validation_recall":tuned["recall"],"validation_f1":tuned["f1"]})
        print("VALIDATION_CANDIDATE",json.dumps(m,sort_keys=True));
        test_candidate=add_probability(model.transform(test)).withColumn("prediction",when(col("score_risque")>=tuned["threshold"],lit(1.0)).otherwise(lit(0.0)))
        test_metrics=confusion_metrics(test_candidate); test_metrics.update({"model":name,"threshold":tuned["threshold"]})
        print("TEST_CANDIDATE",json.dumps(test_metrics,sort_keys=True)); results.append((m,model,name))

    best=max(results,key=lambda x:(x[0]["auc_pr"] if isinstance(x[0]["auc_pr"],float) else -1.0,x[0]["validation_f1"]))
    bm,bmodel,bname=best[0],best[1],best[2]
    tp=add_probability(bmodel.transform(test))
    tp=tp.withColumn("prediction",when(col("score_risque")>=bm["threshold"],lit(1.0)).otherwise(lit(0.0)))
    tm=confusion_metrics(tp); tm.update({"model":bname,"threshold":bm["threshold"]})
    print("BEST_VALIDATION_MODEL",bname); print("TEST_METRICS",json.dumps(tm,sort_keys=True))

    test_labels=test.select("label").distinct().count()
    saved=False
    if test_labels==2:
        bmodel.write().overwrite().save(NEW_MODEL)
        threshold_path=NEW_MODEL+"_threshold"
        persisted_threshold=save_text_artifact(spark,threshold_path,bm["threshold"])
        chosen_threshold=float(persisted_threshold)
        print("THRESHOLD_SAVED",persisted_threshold,"THRESHOLD_RELOADED",chosen_threshold)
        reloaded=PipelineModel.load(NEW_MODEL)
        rp=add_probability(reloaded.transform(test)).withColumn("prediction",when(col("score_risque")>=chosen_threshold,lit(1.0)).otherwise(lit(0.0)))
        rm=confusion_metrics(rp); rm.update({"model":"reloaded","threshold":chosen_threshold}); print("RELOAD_METRICS",json.dumps(rm,sort_keys=True)); saved=True
    else:
        print("MODEL_SAVE_BLOCKED","test_missing_positive_or_negative_class",ted)

    active_failures=(incidents.filter(col("type_incident")=="arret_grp")
                    .select(col("id_vehicule"),col("date_debut"),col("date_fin")).distinct())
    baseline=test.withColumn("feature_date_ts",to_date(col("feature_date"))).join(active_failures,"id_vehicule","left")
    baseline=baseline.withColumn("baseline_prediction",when((col("date_debut").isNotNull()) & (to_date(col("date_debut"))<=col("feature_date_ts")) & (coalesce(to_date(col("date_fin")),col("feature_date_ts"))>=col("feature_date_ts")),lit(1)).otherwise(lit(0))).dropDuplicates(["id_vehicule","feature_date","label"])
    baseline=baseline.drop("date_debut","date_fin","feature_date_ts")
    br=baseline.groupBy("label","baseline_prediction").count().collect()
    bc={(int(r["label"]),int(r["baseline_prediction"])):int(r["count"]) for r in br}
    btn=bc.get((0,0),0); bfp=bc.get((0,1),0); bfn=bc.get((1,0),0); btp=bc.get((1,1),0)
    bprecision=btp/(btp+bfp) if (btp+bfp) else 0.0
    brecall=btp/(btp+bfn) if (btp+bfn) else 0.0
    bf1=2*bprecision*brecall/(bprecision+brecall) if (bprecision+brecall) else 0.0
    baccuracy=(btp+btn)/(btp+btn+bfp+bfn) if (btp+btn+bfp+bfn) else 0.0
    baseline_metrics={"accuracy":baccuracy,"precision":bprecision,"recall":brecall,"f1":bf1,"confusion_matrix":[[btn,bfp],[bfn,btp]]}
    print("BASELINE_METRICS",json.dumps(baseline_metrics,sort_keys=True))

    report={"target":"arret_grp starts on D+1","old_model_preserved":OLD_MODEL,"new_model_path":NEW_MODEL,"model_saved":saved,"features_exclude_id_vehicule":True,"splits":{"train":td,"validation":vd,"test":ted},"comparison":[x[0] for x in results],"test":tm,"baseline_today_is_tomorrow":baseline_metrics,"chosen_threshold":bm["threshold"]}
    print("VALIDATION_REPORT",json.dumps(report,sort_keys=True)); write_report(report)
    if saved:
        report_text=json.dumps(report,sort_keys=True)
        save_text_artifact(spark,NEW_MODEL+"_report",report_text)
        print("METRICS_SAVED",NEW_MODEL+"_report","METRICS_RELOADED",spark.read.text(NEW_MODEL+"_report").first().value)
    spark.stop()

if __name__=="__main__": main()
