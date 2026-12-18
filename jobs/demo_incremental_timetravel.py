"""
Demo Hudi sur silver_mesures : historique des commits, TIME TRAVEL et lecture INCREMENTALE.
Usage : spark-submit demo_incremental_timetravel.py [instant_de_commit]
Par defaut : l'avant-dernier commit (montre ce qu'a ajoute la derniere execution de silver_ingest).
"""
import os, sys
from pyspark.sql import SparkSession

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
SILVER_PATH = "s3a://silver/silver_mesures/"

spark = (SparkSession.builder.appName("demo_hudi")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_USER)
         .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

actuel = spark.read.format("hudi").load(SILVER_PATH)
n_actuel = actuel.count()

print("\n=== 1. HISTORIQUE : commits Hudi (timeline) et lignes ecrites par commit ===")
chemin = spark._jvm.org.apache.hadoop.fs.Path(SILVER_PATH + ".hoodie")
fs = chemin.getFileSystem(spark._jsc.hadoopConfiguration())
commits = sorted(f.getPath().getName().split(".")[0]
                 for f in fs.listStatus(chemin) if f.getPath().getName().endswith(".commit"))
print("Commits de la timeline :", commits)
actuel.groupBy("_hoodie_commit_time").count().orderBy("_hoodie_commit_time").show(50, truncate=False)

if len(commits) < 2 and len(sys.argv) < 2:
    print("Il faut au moins 2 commits : relance silver_ingest apres avoir laisse Bronze se remplir, puis relance cette demo.")
    sys.exit(0)

instant = sys.argv[1] if len(sys.argv) > 1 else commits[-2]
print(f"Instant choisi : {instant}")

print("\n=== 2. TIME TRAVEL : la table telle qu'elle etait a cet instant ===")
passe = spark.read.format("hudi").option("as.of.instant", instant).load(SILVER_PATH)
n_passe = passe.count()
print(f"Lignes a l'instant {instant} : {n_passe}")
print(f"Lignes maintenant           : {n_actuel}")
print(f"Difference                  : {n_actuel - n_passe}")

print("\n=== 3. LECTURE INCREMENTALE : uniquement ce qui a change apres cet instant ===")
inc = (spark.read.format("hudi")
       .option("hoodie.datasource.query.type", "incremental")
       .option("hoodie.datasource.read.begin.instanttime", instant)
       .load(SILVER_PATH))
print(f"Lignes nouvelles ou modifiees depuis {instant} : {inc.count()}")
inc.select("_hoodie_commit_time", "id_vehicule", "ts", "temperature", "hors_plage").orderBy("ts").show(5, truncate=False)

print("\n=== 4. INSERTIONS vs MISES A JOUR (upsert) entre l'instant choisi et maintenant ===")
from pyspark.sql.functions import col
cles = ["id_vehicule", "ts"]
nouveau = inc.select(*cles, col("msg_id").alias("msg_new"), col("temperature").alias("temp_new"))
ancien = passe.select(*cles, col("msg_id").alias("msg_old"), col("temperature").alias("temp_old"))
j = nouveau.join(ancien, cles, "left")
n_ins = j.filter(col("msg_old").isNull()).count()
maj = j.filter(col("msg_old").isNotNull())
n_maj = maj.count()
n_meme = maj.filter(col("msg_new") == col("msg_old")).count()
print(f"Nouvelles cles inserees                          : {n_ins}")
print(f"Cles deja presentes, ecrasees (mises a jour)     : {n_maj}")
print(f"  dont meme msg_id (message rejoue a l'identique): {n_meme}")
print(f"  dont msg_id different (autre mesure, meme cle) : {n_maj - n_meme}")
maj.show(5, truncate=False)
