"""
Job Spark (batch) : Bronze (Parquet) -> Silver (table Hudi 'silver_mesures', Copy-on-Write).
Etapes : validation -> deduplication -> filtre des valeurs aberrantes -> enrichissement t_min/t_max -> upsert Hudi.
INCREMENTAL : ne traite que les lignes Bronze arrivees apres la derniere execution (filtre sur ingest_ts).
Idempotent : le relancer sur les memes donnees ne cree pas de doublons (upsert sur id_vehicule + ts).
Usage : spark-submit silver_ingest.py [YYYY-MM-DD]   (date optionnelle pour ne traiter qu'une partition)
Rechargement complet : variable d'environnement FULL_RELOAD=1
"""
import os, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[0]))
from common.config import S3_USER, S3_PASS, S3_ENDPOINT, SILVER_PATH, BRONZE_PATH
from common.spark_session import build_spark
from pyspark.errors import AnalysisException
from pyspark.sql.functions import col, when, lit, max as spark_max

T_ABERRANTE_MIN, T_ABERRANTE_MAX = -40.0, 60.0

spark = build_spark("silver_mesures")
spark.sparkContext.setLogLevel("WARN")

bronze = spark.read.parquet(BRONZE_PATH)
args = [a for a in sys.argv[1:] if not a.startswith("--")]
if args:
    bronze = bronze.filter(col("date") == args[0])

# Optional bounded replay. BACKFILL bypasses the global ingest_ts watermark so
# older event-time partitions can be reprocessed idempotently through Hudi upsert.
start_date = os.environ.get("START_DATE")
end_date = os.environ.get("END_DATE")
if bool(start_date) != bool(end_date):
    raise ValueError("START_DATE and END_DATE must be supplied together (YYYY-MM-DD)")
if start_date:
    if start_date > end_date:
        raise ValueError("START_DATE must be on or before END_DATE")
    bronze = bronze.filter((col("date") >= lit(start_date)) & (col("date") <= lit(end_date)))
    print(f"[silver] bounded event-date range: {start_date}..{end_date}")

# Mode incremental : on ne reprend que ce qui est arrive en Bronze depuis la derniere execution
dernier = None
if os.environ.get("FULL_RELOAD") != "1" and os.environ.get("BACKFILL") != "1":
    try:
        dernier = spark.read.format("hudi").load(SILVER_PATH).agg(spark_max("ingest_ts")).collect()[0][0]
    except AnalysisException as exc:
        print("[silver] INFO: table absente, chargement complet du premier Bronze")
        dernier = None
    except Exception:
        import traceback
        traceback.print_exc()
        print("[silver] ERROR: echec reel de lecture Hudi", file=sys.stderr)
        raise
if dernier is not None:
    print(f"[silver] mode incremental : lignes Bronze avec ingest_ts > {dernier}")
    bronze = bronze.filter(col("ingest_ts") > lit(dernier))
else:
    mode = "replay borne sans watermark" if os.environ.get("BACKFILL") == "1" else "chargement complet de Bronze"
    print(f"[silver] {mode}")

# 1. Validation : messages lisibles, champs essentiels presents, produit connu
valides = (bronze.filter(col("id_vehicule").isNotNull() & col("ts_event").isNotNull()
                         & col("temperature").isNotNull() & col("msg_id").isNotNull()
                         & col("type_produit").isin("frais", "surgele"))).cache()

# 2. Deduplication (meme msg_id = meme mesure rejouee)
dedup = valides.dropDuplicates(["msg_id"])

# 3. Valeurs aberrantes (capteur defaillant)
sans_aberrantes = dedup.filter(col("temperature").between(T_ABERRANTE_MIN, T_ABERRANTE_MAX))

# 4. Enrichissement : plage cible selon le produit
t_min = when(col("type_produit") == "frais", 0.0).otherwise(-25.0)
t_max = when(col("type_produit") == "frais", 4.0).otherwise(-18.0)
silver = (sans_aberrantes
          .withColumn("t_min", t_min).withColumn("t_max", t_max)
          .withColumn("hors_plage", (col("temperature") < col("t_min")) | (col("temperature") > col("t_max")))
          .select(col("id_vehicule"), col("ts_event").alias("ts"), "msg_id", "temperature",
                  "porte_ouverte", "groupe_froid_actif", "lat", "lon", "type_produit",
                  "anciennete_jours", "t_min", "t_max", "hors_plage", "ingest_ts", "date"))

# Statistiques pour le rapport
n_bronze, n_valides = bronze.count(), valides.count()
n_dedup, n_ok = dedup.count(), sans_aberrantes.count()

# 5. Upsert Hudi (Copy-on-Write), cle composite id_vehicule + ts
hudi = {
    "hoodie.table.name": "silver_mesures",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.recordkey.field": "id_vehicule,ts",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "date",
    "hoodie.datasource.write.hive_style_partitioning": "true",
}
if n_ok > 0:
    silver.write.format("hudi").options(**hudi).mode("append").save(SILVER_PATH)
else:
    print("[silver] rien de nouveau en Bronze : aucune ecriture, aucun commit.")

n_silver = spark.read.format("hudi").load(SILVER_PATH).count()
print("=" * 60)
print(f"Bronze (lignes a traiter)        : {n_bronze}")
print(f"  - illisibles / incomplets      : {n_bronze - n_valides}")
print(f"  - doublons supprimes           : {n_valides - n_dedup}")
print(f"  - valeurs aberrantes supprimees: {n_dedup - n_ok}")
print(f"Lignes ecrites vers Silver       : {n_ok}")
print(f"Total dans silver_mesures (Hudi) : {n_silver}")
print("=" * 60)
