import org.apache.spark.sql.functions._

sc.setLogLevel("ERROR")

val path = "hdfs://namenode:8020/data/logs/bronze/dt=2025-12-24/hour=20"
val logs = spark.read.parquet(path).cache()

println("===== SCHEMA =====")
logs.printSchema()

println("===== SAMPLE =====")
logs.show(10, false)

println("===== COUNT =====")
println("Events in this partition = " + logs.count())

println("DONE 01")
