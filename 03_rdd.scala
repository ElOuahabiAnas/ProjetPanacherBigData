sc.setLogLevel("ERROR")

val path = "hdfs://namenode:8020/data/logs/bronze/dt=2025-12-24/hour=20"
val logs = spark.read.parquet(path).cache()

println("===== RDD: errors par host (top 10) =====")
val errByHost = logs.select("host", "level").rdd
  .map(r => (r.getString(0), if (r.getString(1) == "ERROR") 1 else 0))
  .reduceByKey(_ + _)
  .sortBy(_._2, ascending = false)

errByHost.take(10).foreach(println)

val out = "hdfs://namenode:8020/data/logs/gold/rdd_top_hosts"
sc.parallelize(errByHost.take(10).map { case (h, c) => s"$h,$c" })
  .coalesce(1)
  .saveAsTextFile(out)

println("GOLD written: " + out)
println("DONE 03")

