from lake_conf import get_spark, BRONZE

spark = get_spark("demo-hudi-minio")
chemin = BRONZE

hpath = spark._jvm.org.apache.hadoop.fs.Path(chemin + "/.hoodie")
fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
timeline = sorted(s.getPath().getName().split(".")[0]
                  for s in fs.listStatus(hpath)
                  if s.getPath().getName().endswith(".commit"))
print("Commits dans la timeline Hudi :", timeline)

premier = timeline[0]

tt = (spark.read.format("hudi")
      .option("as.of.instant", premier)
      .load(chemin))
print("TIME TRAVEL (au commit", premier, ") :", tt.count(), "lignes")

inc = (spark.read.format("hudi")
       .option("hoodie.datasource.query.type", "incremental")
       .option("hoodie.datasource.read.begin.instanttime", premier)
       .load(chemin))
print("INCRÉMENTAL (après", premier, ") :", inc.count(), "lignes")
inc.select("_hoodie_commit_time", "meter_id", "ts", "kwh").show(5)