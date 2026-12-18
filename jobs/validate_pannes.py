"""
Validation : les incidents injectes par le simulateur (verite_terrain.jsonl) sont-ils retrouves dans silver_mesures ?
Criteres (un evenement est 'detecte' si le signal attendu est present dans Silver sur >= 80 % de sa duree) :
  - porte_longue      : mesures avec porte_ouverte = true
  - panne_groupe      : mesures avec groupe_froid_actif = false
  - derive            : au moins une mesure hors_plage (dans la derive ou l'heure qui suit)
Mesure aussi le delai avant la premiere mesure hors plage, et les mesures hors plage SANS evenement (faux positifs).
Rapport ecrit dans /opt/jobs/rapport_validation.txt
"""
import os, json
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as ssum, min as smin, when, date_format

TRUTH = "/opt/data/verite_terrain.jsonl"
SILVER_PATH = "s3a://silver/silver_mesures/"
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
STEP = 30            # secondes simulees entre deux mesures
GRACE_S = 1800       # tolerance apres un evenement (retour a la normale thermique)
DERIVE_SUITE_S = 3600  # la derive est suivie d'une panne d'1 h
FMT = "%Y-%m-%dT%H:%M:%SZ"
P = lambda s: datetime.strptime(s, FMT)
F = lambda d: d.strftime(FMT)

# ---- 1. verite terrain -> intervalles
evts = sorted((json.loads(l) for l in open(TRUTH) if l.strip()), key=lambda e: e["ts"])
ouverts, intervalles = {}, []
for e in evts:
    k = (e["id_vehicule"], e["evenement"])
    if e["phase"] == "debut":
        ouverts[k] = e["ts"]
    elif k in ouverts:
        intervalles.append((k[0], k[1], ouverts.pop(k), e["ts"]))
if not evts:
    raise SystemExit("verite_terrain.jsonl est vide : arrete le simulateur avec Ctrl+C (cela ecrit le fichier) puis relance.")

# ---- 2. Silver
spark = (SparkSession.builder.appName("validate_pannes")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
         .config("spark.hadoop.fs.s3a.access.key", S3_USER)
         .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
silver = (spark.read.format("hudi").load(SILVER_PATH)
          .withColumn("ts_str", date_format(col("ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")).cache())

def mesurer(v, deb, fin_exclue):
    r = (silver.filter((col("id_vehicule") == v) & (col("ts_str") >= deb) & (col("ts_str") < fin_exclue))
         .agg(count("*").alias("n"),
              ssum(col("porte_ouverte").cast("int")).alias("porte"),
              ssum((~col("groupe_froid_actif")).cast("int")).alias("panne"),
              ssum(col("hors_plage").cast("int")).alias("hors"),
              smin(when(col("hors_plage"), col("ts_str"))).alias("premiere")).collect()[0])
    return r["n"] or 0, r["porte"] or 0, r["panne"] or 0, r["hors"] or 0, r["premiere"]

lignes = []
def out(s=""):
    print(s); lignes.append(s)

out("=" * 78)
out("VALIDATION DES INCIDENTS INJECTES vs silver_mesures")
out("=" * 78)
detectes, fenetres = 0, {}
for v, typ, deb, fin in intervalles:
    attendu = int((P(fin) - P(deb)).total_seconds() // STEP)
    if typ == "derive":
        fin_eval = F(P(fin) + timedelta(seconds=DERIVE_SUITE_S))
    else:
        fin_eval = fin
    n, porte, panne, hors, premiere = mesurer(v, deb, fin_eval)
    if typ == "porte_longue":   signal, ok = porte, porte >= 0.8 * attendu
    elif typ == "panne_groupe": signal, ok = panne, panne >= 0.8 * attendu
    else:                       signal, ok = hors, hors > 0
    # delai avant 1ere mesure hors plage (fenetre elargie de la tolerance)
    _, _, _, hors_l, prem_l = mesurer(v, deb, F(P(fin_eval) + timedelta(seconds=GRACE_S)))
    delai = f"{(P(prem_l) - P(deb)).total_seconds() / 60:.1f} min" if prem_l else "jamais"
    detectes += ok
    fenetres.setdefault(v, []).append((deb, F(P(fin_eval) + timedelta(seconds=GRACE_S))))
    cible = f"{signal}/{attendu}" if typ != "derive" else f"{signal} hors plage"
    out(f"{'OK ' if ok else 'RATE'} {v} {typ:<14} {deb} -> {fin}  signal: {cible:<18} 1ere mesure hors plage apres: {delai}")

out("-" * 78)
out(f"Evenements detectes : {detectes}/{len(intervalles)} ({100 * detectes / len(intervalles):.0f} %)")

# ---- 3. faux positifs : mesures hors plage hors de toute fenetre d'evenement
hors_rows = silver.filter(col("hors_plage")).select("id_vehicule", "ts_str").collect()
fp, tot = {}, {}
for r in hors_rows:
    v, t = r["id_vehicule"], r["ts_str"]
    tot[v] = tot.get(v, 0) + 1
    if not any(d <= t < f for d, f in fenetres.get(v, [])):
        fp[v] = fp.get(v, 0) + 1
n_par_v = {r["id_vehicule"]: r["count"] for r in silver.groupBy("id_vehicule").count().collect()}
out("")
out("Mesures hors plage sans evenement associe (faux positifs / bruit) :")
for v in sorted(n_par_v):
    out(f"  {v}: {fp.get(v, 0)} sur {n_par_v[v]} mesures (hors plage au total : {tot.get(v, 0)})")
out("=" * 78)
with open("/opt/jobs/rapport_validation.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(lignes) + "\n")
