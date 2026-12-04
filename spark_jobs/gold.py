"""
Tache 3 - Traitements Spark pour le projet Smart Grid ISSE-03.
Entrée : table Hudi Silver.
Sorties : tables Hudi Gold (agrégats, profils KMeans, anomalies).
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from lake_conf import (
    get_spark, SILVER, GOLD_DAILY, GOLD_PROFILE, GOLD_ANOMALIES
)

spark = get_spark("smart-grid-tache3-gold")

# 1) Charger Silver et préparer les colonnes nécessaires
silver = spark.read.format("hudi").load(SILVER)
silver = silver.drop(*[c for c in silver.columns if c.startswith("_hoodie_")])
silver = (silver
    .withColumn("ts", F.to_timestamp("ts"))
    .withColumn("jour", F.to_date("jour"))
    .withColumn("kwh", F.col("kwh").cast("double"))
    .filter(F.col("meter_id").isNotNull() & F.col("ts").isNotNull() &
            F.col("kwh").isNotNull() & (F.col("kwh") >= 0)))

if silver.limit(1).count() == 0:
    raise RuntimeError("La table Silver est vide. Exécuter ingestion_hudi.py puis silver.py.")

silver.createOrReplaceTempView("silver_releves")

# 2) Spark SQL : agrégation quotidienne par jour, groupe ACORN et tarif
daily = spark.sql("""
    SELECT jour,
           COALESCE(acorn_groupe, 'Inconnu') AS acorn_groupe,
           COALESCE(tarif, 'Inconnu') AS tarif,
           COUNT(*) AS nombre_releves,
           COUNT(DISTINCT meter_id) AS nombre_compteurs,
           ROUND(SUM(kwh), 4) AS consommation_kwh,
           ROUND(AVG(kwh), 6) AS consommation_moyenne_kwh,
           ROUND(MAX(kwh), 6) AS pic_kwh
    FROM silver_releves
    GROUP BY jour, COALESCE(acorn_groupe, 'Inconnu'),
             COALESCE(tarif, 'Inconnu')
""")

# 3) DataFrames : caractéristiques de consommation par compteur
profiles = (silver.groupBy("meter_id")
    .agg(
        F.count("*").alias("nombre_releves"),
        F.sum("kwh").alias("consommation_totale_kwh"),
        F.avg("kwh").alias("moyenne_kwh"),
        F.stddev_pop("kwh").alias("ecart_type_kwh"),
        F.max("kwh").alias("pic_kwh"),
        F.avg(F.when(F.hour("ts").between(7, 21), F.col("kwh"))).alias("moyenne_jour_kwh"),
        F.avg(F.when((F.hour("ts") < 7) | (F.hour("ts") >= 21), F.col("kwh"))).alias("moyenne_nuit_kwh"),
        F.first("tarif", ignorenulls=True).alias("tarif"),
        F.first("acorn_groupe", ignorenulls=True).alias("acorn_groupe")
    )
    .fillna({"ecart_type_kwh": 0.0, "moyenne_jour_kwh": 0.0, "moyenne_nuit_kwh": 0.0})
)

# 4) MLlib KMeans : clustering des profils de compteurs
feature_cols = ["moyenne_kwh", "ecart_type_kwh", "pic_kwh",
                "moyenne_jour_kwh", "moyenne_nuit_kwh"]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw",
                           handleInvalid="keep")
assembled = assembler.transform(profiles)
scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                        withMean=True, withStd=True)
scaler_model = scaler.fit(assembled)
scaled = scaler_model.transform(assembled)

n_meters = profiles.count()
if n_meters >= 3:
    model = KMeans(k=3, seed=42, featuresCol="features",
                  predictionCol="cluster").fit(scaled)
    profiled = model.transform(scaled)
else:
    profiled = scaled.withColumn("cluster", F.lit(0))

profile_gold = profiled.select(
    "meter_id", "nombre_releves", "consommation_totale_kwh",
    "moyenne_kwh", "ecart_type_kwh", "pic_kwh",
    "moyenne_jour_kwh", "moyenne_nuit_kwh", "tarif", "acorn_groupe",
    "cluster"
)

# 5) Détection statistique des anomalies : kWh > moyenne compteur + 3 écarts-types
meter_stats = silver.groupBy("meter_id").agg(
    F.avg("kwh").alias("moyenne_compteur"),
    F.stddev_pop("kwh").alias("std_compteur")
)
anomalies = (silver.join(meter_stats, "meter_id", "inner")
    .withColumn("seuil_anomalie",
        F.col("moyenne_compteur") + F.lit(3.0) * F.coalesce(F.col("std_compteur"), F.lit(0.0)))
    .filter(F.col("kwh") > F.col("seuil_anomalie"))
    .select("meter_id", "ts", "jour", "kwh", "moyenne_compteur",
            "std_compteur", "seuil_anomalie", "tarif", "acorn_groupe")
    .withColumn("type_anomalie", F.lit("pic_consommation_3sigma"))
)

def write_hudi(df, path, table, key, partition):
    opts = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.precombine.field": "ts" if "ts" in df.columns else "jour" if "jour" in df.columns else key,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            if not partition else "org.apache.hudi.keygen.SimpleKeyGenerator",
    }
    if partition:
        opts["hoodie.datasource.write.partitionpath.field"] = partition
    (df.write.format("hudi").options(**opts).mode("append").save(path))

# Gold daily : clé composite métier ; partition par jour
daily = (daily
    .withColumn("record_key", F.concat_ws("|", "jour", "acorn_groupe", "tarif"))
    .withColumn("ts", F.to_timestamp(F.col("jour").cast("string"))))
write_hudi(daily, GOLD_DAILY, "gold_consommation_quotidienne", "record_key", "jour")

# Profiles : un enregistrement par compteur
profile_gold = profile_gold.withColumn("record_key", F.col("meter_id"))
profile_gold = profile_gold.withColumn("ts", F.current_timestamp())
write_hudi(profile_gold, GOLD_PROFILE, "gold_profils_compteurs", "record_key", None)

# Anomalies : clé stable compteur + timestamp
anomalies = anomalies.withColumn(
    "record_key", F.concat_ws("|", "meter_id", F.date_format("ts", "yyyy-MM-dd HH:mm:ss")))
write_hudi(anomalies, GOLD_ANOMALIES, "gold_anomalies", "record_key", "jour")

print("TACHE 3 - Résultats Gold")
print("Compteurs profilés :", profile_gold.count())
print("Agrégats quotidiens :", daily.count())
print("Anomalies détectées :", anomalies.count())
print("Gold daily :", GOLD_DAILY)
print("Gold profiles :", GOLD_PROFILE)
print("Gold anomalies :", GOLD_ANOMALIES)
