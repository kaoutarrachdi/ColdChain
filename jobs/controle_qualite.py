"""
Controle qualite Bronze -> Silver : prouve que les donnees sont coherentes.
Verifications : cles uniques, aucune valeur aberrante ni null en Silver, t_min/t_max et hors_plage coherents,
reconciliation Bronze -> Silver (lignes attendues = lignes presentes), resume par vehicule.
Rapport ecrit dans /opt/jobs/rapport_controle_qualite.txt
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, min as smin, max as smax, round as sround, when

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
BRONZE_PATH, SILVER_PATH = "s3a://bronze/temperature/", "s3a://silver/silver_mesures/"
TMIN_ABERRANTE, TMAX_ABERRANTE = -40.0, 60.0

spark = (SparkSession.builder.appName("controle_qualite")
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
spark.sparkContext.setLogLevel("ERROR")

bronze = spark.read.parquet(BRONZE_PATH)
silver = spark.read.format("hudi").load(SILVER_PATH).cache()
lignes = []
def out(s=""):
    print(s); lignes.append(s)
def verdict(ok): return "PASS" if ok else "FAIL"

# ---- Bronze
n_bronze = bronze.count()
valides = bronze.filter(col("id_vehicule").isNotNull() & col("ts_event").isNotNull() & col("temperature").isNotNull()
                        & col("msg_id").isNotNull() & col("type_produit").isin("frais", "surgele"))
n_valides = valides.count()
uniques = valides.dropDuplicates(["msg_id"])
n_uniques = uniques.count()
attendu = uniques.filter(col("temperature").between(TMIN_ABERRANTE, TMAX_ABERRANTE)).count()

# ---- Silver
n_silver = silver.count()
n_cles = silver.select("id_vehicule", "ts").distinct().count()
n_msg = silver.select("msg_id").distinct().count()
aberr = silver.filter(~col("temperature").between(TMIN_ABERRANTE, TMAX_ABERRANTE)).count()
nulls = silver.filter(col("id_vehicule").isNull() | col("ts").isNull() | col("temperature").isNull()
                      | col("type_produit").isNull()).count()
plage_fausse = silver.filter(
    ((col("type_produit") == "frais") & ((col("t_min") != 0.0) | (col("t_max") != 4.0))) |
    ((col("type_produit") == "surgele") & ((col("t_min") != -25.0) | (col("t_max") != -18.0)))).count()
flag_faux = silver.filter(col("hors_plage") != ((col("temperature") < col("t_min")) | (col("temperature") > col("t_max")))).count()

out("=" * 74)
out("CONTROLE QUALITE  Bronze -> Silver")
out("=" * 74)
out(f"Bronze : {n_bronze} lignes | illisibles/incomplets : {n_bronze - n_valides} | doublons (msg_id) : {n_valides - n_uniques}"
    f" ({100 * (n_valides - n_uniques) / max(n_valides, 1):.1f} %)")
out(f"         valeurs aberrantes : {n_uniques - attendu} ({100 * (n_uniques - attendu) / max(n_uniques, 1):.1f} %)")
out(f"Silver : {n_silver} lignes")
out("-" * 74)
out(f"[{verdict(n_cles == n_silver)}] Cles (id_vehicule, ts) uniques : {n_cles} cles distinctes pour {n_silver} lignes")
out(f"[{verdict(n_msg == n_silver)}] Aucun doublon de msg_id en Silver : {n_msg} msg_id distincts")
out(f"[{verdict(aberr == 0)}] Aucune temperature aberrante en Silver (hors [{TMIN_ABERRANTE:.0f}, {TMAX_ABERRANTE:.0f}]) : {aberr}")
out(f"[{verdict(nulls == 0)}] Aucun null dans id_vehicule / ts / temperature / type_produit : {nulls}")
out(f"[{verdict(plage_fausse == 0)}] t_min / t_max coherents avec type_produit : {plage_fausse} erreur(s)")
out(f"[{verdict(flag_faux == 0)}] hors_plage coherent avec temperature / t_min / t_max : {flag_faux} erreur(s)")
if n_silver == attendu:
    out(f"[PASS] Reconciliation : Bronze valide - doublons - aberrantes = {attendu} = lignes Silver")
elif n_silver < attendu:
    out(f"[EN ATTENTE] Silver ({n_silver}) < attendu ({attendu}) : {attendu - n_silver} lignes Bronze pas encore traitees. Relance spark-silver.")
else:
    out(f"[FAIL] Silver ({n_silver}) > attendu ({attendu}) : lignes en trop")
out("-" * 74)
out("Resume par vehicule :")
resume = (silver.groupBy("id_vehicule", "type_produit")
          .agg(count("*").alias("mesures"), sround(avg("temperature"), 2).alias("t_moy"),
               smin("temperature").alias("t_min_obs"), smax("temperature").alias("t_max_obs"),
               sround(100 * avg(col("hors_plage").cast("int")), 1).alias("pct_hors_plage"),
               sround(100 * avg(col("porte_ouverte").cast("int")), 1).alias("pct_porte_ouverte"),
               sround(100 * avg((~col("groupe_froid_actif")).cast("int")), 1).alias("pct_groupe_arret"))
          .orderBy("id_vehicule"))
for r in resume.collect():
    out(f"  {r['id_vehicule']} {r['type_produit']:<7} mesures={r['mesures']:<6} T moy={r['t_moy']:<7} min={r['t_min_obs']:<7} max={r['t_max_obs']:<7}"
        f" hors plage={r['pct_hors_plage']} %  porte ouverte={r['pct_porte_ouverte']} %  groupe a l'arret={r['pct_groupe_arret']} %")
dates_b = sorted(r[0] for r in bronze.select("date").distinct().collect())
dates_s = sorted(r[0] for r in silver.select("date").distinct().collect())
out("-" * 74)
out(f"Partitions date= : Bronze {dates_b} | Silver {dates_s}")
out("=" * 74)
with open("/opt/jobs/rapport_controle_qualite.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(lignes) + "\n")
