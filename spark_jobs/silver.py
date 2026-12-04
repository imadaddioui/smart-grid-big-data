from pyspark.sql.functions import col, when, trim, broadcast
from lake_conf import get_spark, BRONZE, SILVER

spark = get_spark("bronze-to-silver-minio")

bronze = spark.read.format("hudi").load(BRONZE)
bronze = bronze.drop(*[c for c in bronze.columns if c.startswith("_hoodie_")])
n_bronze = bronze.count()

propre = (bronze
    .filter(col("meter_id").isNotNull() & col("ts").isNotNull() & col("kwh").isNotNull())
    .filter(col("kwh") >= 0)
    .dropDuplicates(["meter_id", "ts"]))

foyers = (spark.read.option("header", True).csv("/data/input/informations_households.csv")
    .select(
        trim(col("LCLid")).alias("meter_id"),
        trim(col("stdorToU")).alias("tarif"),
        trim(col("Acorn")).alias("acorn"),
        trim(col("Acorn_grouped")).alias("acorn_groupe"),
    )
    .withColumn("acorn_groupe",
        when(col("acorn_groupe").isin("ACORN-", "ACORN-U"), "Inconnu")
        .otherwise(col("acorn_groupe")))
    .withColumn("acorn",
        when(col("acorn").isin("ACORN-", "ACORN-U"), "Inconnu")
        .otherwise(col("acorn")))
    .dropDuplicates(["meter_id"]))

silver = propre.join(broadcast(foyers), on="meter_id", how="left")

hudi_options = {
    "hoodie.table.name": "releves_silver",
    "hoodie.datasource.write.recordkey.field": "meter_id,ts",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "jour",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
}

(silver.write.format("hudi").options(**hudi_options)
    .mode("append").save(SILVER))

print("Bronze :", n_bronze, "lignes")
print("Silver :", silver.count(), "lignes")
print("Lignes sans info foyer :", silver.filter(col("tarif").isNull()).count())
silver.printSchema()
silver.show(5)