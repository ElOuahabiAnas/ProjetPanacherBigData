import org.apache.spark.sql.functions._

sc.setLogLevel("ERROR")

val path = "hdfs://namenode:8020/data/logs/bronze/dt=2025-12-24/hour=20"
val logs = spark.read.parquet(path)
  .withColumn("dt", date_format(col("event_time"), "yyyy-MM-dd"))
  .withColumn("hour", date_format(col("event_time"), "HH"))
  .cache()

println("===== DATAFRAME: stats par service =====")
val byService = logs.groupBy("service")
  .agg(
    count("*").as("events"),
    sum(when(col("level") === "ERROR", 1).otherwise(0)).as("errors"),
    round(avg(col("responseTimeMs")), 2).as("avg_rt_ms")
  )
  .orderBy(desc("errors"), desc("events"))

byService.show(50, false)

val goldServicePath = "hdfs://namenode:8020/data/logs/gold/by_service"
byService.write.mode("overwrite").parquet(goldServicePath)
println("GOLD written: " + goldServicePath)

println("===== SPARK SQL: stats par heure et service =====")
logs.createOrReplaceTempView("logs")

val sqlResult = spark.sql("""
SELECT dt, hour, service,
       COUNT(*) AS events,
       SUM(CASE WHEN level='ERROR' THEN 1 ELSE 0 END) AS errors,
       ROUND(AVG(responseTimeMs),2) AS avg_rt_ms
FROM logs
GROUP BY dt, hour, service
ORDER BY errors DESC, events DESC
LIMIT 30
""")

sqlResult.show(50, false)

val goldSqlPath = "hdfs://namenode:8020/data/logs/gold/sql_hourly_service"
sqlResult.write.mode("overwrite").parquet(goldSqlPath)
println("GOLD written: " + goldSqlPath)

println("DONE 02")
