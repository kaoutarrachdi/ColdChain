"""Single Spark/Hudi/S3A session builder."""
from pyspark.sql import SparkSession
from .config import S3_ENDPOINT, S3_USER, S3_PASS


def build_spark(app_name: str, hudi: bool = True) -> SparkSession:
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
               .config("spark.hadoop.fs.s3a.access.key", S3_USER)
               .config("spark.hadoop.fs.s3a.secret.key", S3_PASS)
               .config("spark.hadoop.fs.s3a.path.style.access", "true")
               .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
               .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if hudi:
        builder = (builder
                   .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
                   .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar"))
    return builder.getOrCreate()
