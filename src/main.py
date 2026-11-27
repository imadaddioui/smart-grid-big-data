# Smart Grid - Analyse Big Data avec Apache Spark
# Imad Addioui - Master 2 IISE - En cours, 2026
# TODO: remplacer par ton code réel (chemin des données, colonnes, modèle MLlib)

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count

spark = SparkSession.builder \
    .appName("SmartGrid") \
    .getOrCreate()

# TODO: mettre le vrai chemin de tes données
df = spark.read.csv("data/consumption.csv", header=True, inferSchema=True)

print("Nombre de lignes :", df.count())
df.printSchema()

# Exemple d'analyse - À ADAPTER à tes colonnes
# df.groupBy("region").agg(avg("consumption").alias("conso_moyenne")).show()

spark.stop()
