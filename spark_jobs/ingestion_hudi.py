from pyspark.sql.functions import from_json, col, to_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from lake_conf import get_spark, BRONZE

spark = get_spark("kafka-to-hudi-minio")

schema = StructType([
    StructField("meter_id", StringType()),
    StructField("ts", StringType()),
    StructField("kwh", DoubleType()),
])

df = (spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "releves")
    .option("startingOffsets", "earliest")
    .load())

releves = (df.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("ts", to_timestamp("ts"))
    .withColumn("jour", to_date("ts")))

hudi_options = {
    "hoodie.table.name": "releves_bronze",
    "hoodie.datasource.write.recordkey.field": "meter_id,ts",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "jour",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
}

(releves.write.format("hudi").options(**hudi_options)
    .mode("append").save(BRONZE))

print("Lignes écrites :", releves.count())