import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object EcomStreamingToHDFS {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("EcomStreamingToHDFS")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "kafka:29092") // inside Docker network
      .option("subscribe", "ecom_events")
      .option("startingOffsets", "latest")
      .load()

    val events = kafkaDF
      .selectExpr("CAST(value AS STRING) AS json")
      .withColumn("eventTime", get_json_object(col("json"), "$.eventTime"))
      .withColumn("eventType", get_json_object(col("json"), "$.eventType"))
      .withColumn("userId", get_json_object(col("json"), "$.userId"))
      .withColumn("sessionId", get_json_object(col("json"), "$.sessionId"))
      .withColumn("productId", get_json_object(col("json"), "$.productId"))
      .withColumn("price", get_json_object(col("json"), "$.price").cast("double"))
      .withColumn("device", get_json_object(col("json"), "$.device"))
      .withColumn("event_ts", to_timestamp(col("eventTime")))
      .withColumn("event_date", to_date(col("event_ts")))
      .withColumn("event_hour", hour(col("event_ts")))
      .drop("json")

    val query = events.writeStream
      .format("parquet")
      .option("path", "hdfs://namenode:9000/datalake/ecom/events_parquet")
      .option("checkpointLocation", "hdfs://namenode:9000/datalake/ecom/checkpoints/events_parquet")
      .partitionBy("event_date", "event_hour")
      .outputMode("append")
      .start()

    query.awaitTermination()
  }
}
