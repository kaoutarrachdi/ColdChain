"""Publish Lakehouse snapshots to PostgreSQL for Grafana presentation.

Hudi remains the system of record. Each JDBC table is a replaceable snapshot,
so rerunning this publisher is idempotent and never writes back to the lakehouse.
"""
import os
from pyspark.sql import SparkSession

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
S3_PASS = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")
JDBC_URL = os.environ.get("DASHBOARD_JDBC_URL", "jdbc:postgresql://presentation-db:5432/coldchain_dashboard")
JDBC_USER = os.environ.get("DASHBOARD_DB_USER", "coldchain")
JDBC_PASSWORD = os.environ.get("DASHBOARD_DB_PASSWORD", "")

TABLES = {
    "silver_measurements": "s3a://silver/silver_mesures/",
    "gold_incidents": "s3a://gold/gold_incidents_trajet/",
    "gold_kpis": "s3a://gold/gold_kpi_quotidien/",
    "gold_risk": "s3a://gold/gold_risque_panne/",
}


def main():
    if not JDBC_PASSWORD:
        raise RuntimeError("DASHBOARD_DB_PASSWORD is required")
    spark = (SparkSession.builder.appName("coldchain_publish_dashboard")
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
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    options = {"url": JDBC_URL, "user": JDBC_USER, "password": JDBC_PASSWORD,
               "driver": "org.postgresql.Driver"}
    try:
        for table, path in TABLES.items():
            hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
            filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
            if not filesystem.exists(hadoop_path):
                if table in ("gold_incidents", "gold_risk", "gold_kpis"):
                    print(f"DASHBOARD_SKIP table={table} reason=table_not_created")
                    continue
                raise FileNotFoundError(f"Required Hudi table is missing: {path}")
            frame = spark.read.format("hudi").load(path)
            frame.write.format("jdbc").options(**options, dbtable=table).mode("overwrite").save()
            print(f"DASHBOARD_PUBLISHED table={table} rows={frame.count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()