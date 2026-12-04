"""
Tache 4 - Export des tables Hudi (Silver + Gold) vers PostgreSQL.
PostgreSQL sert de couche de service pour le tableau de bord (Streamlit).
Lancé par le DAG Airflow `smartgrid_pipeline`.
"""
from pyspark.sql import functions as F
from lake_conf import get_spark, SILVER, GOLD_DAILY, GOLD_PROFILE, GOLD_ANOMALIES

JDBC_URL = "jdbc:postgresql://postgres:5432/smartgrid"
PROPS = {"user": "postgres", "password": "password", "driver": "org.postgresql.Driver"}

spark = get_spark("export-hudi-to-postgres")


def lire(path):
    df = spark.read.format("hudi").load(path)
    return df.drop(*[c for c in df.columns if c.startswith("_hoodie_")])


def ecrire(df, table):
    # overwrite + truncate : la table est conservée (vue/droits), seules les lignes sont remplacées
    (df.write.mode("overwrite").option("truncate", "true")
        .jdbc(JDBC_URL, table, properties=PROPS))
    print(f"EXPORT {table} : {df.count()} lignes")


silver = (lire(SILVER)
    .withColumn("ts", F.to_timestamp("ts"))
    .withColumn("jour", F.to_date("jour"))
    .select("meter_id", "ts", "jour", "kwh", "tarif", "acorn", "acorn_groupe"))
ecrire(silver, "silver_releves")

daily = (lire(GOLD_DAILY).withColumn("jour", F.to_date("jour"))
    .drop("record_key", "ts"))
ecrire(daily, "gold_consommation_quotidienne")

profils = lire(GOLD_PROFILE).drop("record_key", "ts")
ecrire(profils, "gold_profils_compteurs")

anomalies = (lire(GOLD_ANOMALIES)
    .withColumn("ts", F.to_timestamp("ts"))
    .withColumn("jour", F.to_date("jour"))
    .drop("record_key"))
ecrire(anomalies, "gold_anomalies")

print("EXPORT TERMINE")
