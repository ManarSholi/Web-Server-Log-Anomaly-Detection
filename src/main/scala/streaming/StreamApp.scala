package streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, count, from_json, max, min, to_timestamp}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object StreamApp {
    private val schema = new StructType().
      add("ip", StringType).
      add("timestamp", StringType).
      add("method", StringType).
      add("url", StringType).
      add("status", IntegerType).
      add("bytes", IntegerType).
      add("attack", BooleanType)

  def main(args: Array[String]): Unit = {
        val spark = SparkSession.builder().
          appName("log-anomaly-stream").
          master("local[*]").
          config("spark.sql.shuffle.partitions", "4").
          config("spark.sql.session.timeZone", "UTC").
          getOrCreate()

        spark.sparkContext.setLogLevel("WARN")

        // Read the kafka topic as a stream
        val raw = spark.readStream.
          format("kafka").
          option("kafka.bootstrap.servers", "localhost:9092").
          option("subscribe", "web-requests").
          option("startingOffsets", "latest").
          load()

        // keep 4 columns, and turn the bytes into text
        val requests = raw.
          select(
            col("partition"),
            col("offset"),
            from_json(col("value").cast("string"), schema).as("e")).
          select(col("partition"), col("offset"), col("e.*")).
          withColumn("event_time", to_timestamp(col("timestamp")))

        requests.printSchema()

        val query = requests.writeStream.
          trigger(Trigger.ProcessingTime("5 seconds")).
          option("checkpointLocation", "checkpoint/step4").
          foreachBatch {
              (batch: DataFrame, batchId: Long) =>
                  println(s"=== Batch $batchId: ${batch.count()} rows ===")
                  batch.groupBy("partition").
                      agg(
                          min("offset").as("first_offset"),
                          max("offset").as("last_offset"),
                          count("*").as("rows")
                      ).
                    orderBy("partition").show()
                  batch.show(4, truncate=false)
          }.start()

        query.awaitTermination()
    }
}
