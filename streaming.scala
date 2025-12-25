import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

val logSchema = new StructType()
  .add("ts", StringType)
  .add("host", StringType)
  .add("level", StringType)
  .add("service", StringType)
  .add("status", IntegerType)
  .add("responseTimeMs", IntegerType)

val kafkaRaw = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "kafka:9092")
  .option("subscribe", "system_logs")
  .option("startingOffsets", "latest")
  .load()

val parsedDf = kafkaRaw
  .selectExpr("CAST(value AS STRING) AS json")
  .select(from_json(col("json"), logSchema).as("e"))
  .select("e.*")
  .withColumn("event_time", to_timestamp(col("ts")))
  .withColumn("dt", date_format(col("event_time"), "yyyy-MM-dd"))
  .withColumn("hour", date_format(col("event_time"), "HH"))

val outPath = "hdfs://namenode:8020/data/logs/bronze"
val chkPath = "hdfs://namenode:8020/chk/logs/bronze"

val q = parsedDf.writeStream
  .format("parquet")
  .option("path", outPath)
  .option("checkpointLocation", chkPath)
  .partitionBy("dt", "hour")
  .outputMode("append")
  .start()

println("Streaming started. Use q.stop() to stop.")
