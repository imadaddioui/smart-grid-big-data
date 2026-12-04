from lake_conf import get_spark, BRONZE, SILVER

spark = get_spark("verif-minio")

for nom, chemin in (("BRONZE", BRONZE), ("SILVER", SILVER)):
    try:
        df = spark.read.format("hudi").load(chemin)
        print(nom, "- Lignes :", df.count())
        print(nom, "- Compteurs :", df.select("meter_id").distinct().count())
        df.printSchema()
    except Exception as e:
        print(nom, "- table introuvable :", str(e)[:200])