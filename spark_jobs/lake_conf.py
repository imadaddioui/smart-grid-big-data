from pyspark.sql import SparkSession

LAKE = "s3a://lake"
BRONZE = LAKE + "/bronze/releves"
SILVER = LAKE + "/silver/releves"
GOLD_DAILY = LAKE + "/gold/consommation_quotidienne"
GOLD_PROFILE = LAKE + "/gold/profils_compteurs"
GOLD_ANOMALIES = LAKE + "/gold/anomalies"


def get_spark(app_name):
    return (SparkSession.builder.appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate())