sc.setLogLevel("ERROR")

val goldSqlPath = "hdfs://namenode:8020/data/logs/gold/sql_hourly_service"
val df = spark.read.parquet(goldSqlPath)

val outCsv = "hdfs://namenode:8020/data/logs/export/sql_hourly_service_csv"
df.coalesce(1).write.mode("overwrite").option("header", "true").csv(outCsv)

println("CSV written to: " + outCsv)
