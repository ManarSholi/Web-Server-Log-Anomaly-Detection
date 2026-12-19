package streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object WindowApp {
    // --- settings ---
    val mongoUri = "mongodb://localhost:27018"
    val dbName   = "weblogs"
    val alertThreshold = 1000 // requests from one IP in one 10-second window

    // write DF into one MongoDB collection
    def writeToMongo(df: DataFrame, collection: String): Unit = {
        df.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", dbName)
          .option("collection", collection)
          .option("operationType", "replace")
          .save()
    }

    // --- called once per micro-batch ---
    def saveBatch(batch: DataFrame, batchId: Long): Unit = {
        val rows = batch.select(
            concat(
                date_format(col("window.start"), "yyyyMMddHHmmss"),
                lit("_"),
                col("ip")
            ).as("_id"),
            col("window.start").as("window_start"),
            col("window.end").as("window_end"),
            col("ip"),
            col("requests"),
            col("attack_count"),
            col("error_count"),
            col("bytes_sum")
        ).cache()

        val n = rows.count()
        if (n > 0) {
            writeToMongo(rows, "window_counts")
            val alerts = rows.filter(col("requests") >= alertThreshold)
            val alertsCount = alerts.count()
            if (alertsCount > 0) writeToMongo(alerts, "alerts")

            println(s"=== Batch $batchId: $n window rows saved, $alertsCount alerts ===")

            rows.orderBy(col("requests").desc).show(5, truncate = false)
        } else {
            println(s"=== Batch $batchId: nothing changed ===")
        }

        rows.unpersist()
    }

    def main(args: Array[String]): Unit = {
        val spark = KafkaSource.session("WindowApp")
        val requests = KafkaSource.requests(spark)

        val counts = requests.
              withWatermark("request_time", "20 seconds").
              groupBy(window(col("request_time"), "10 seconds"), col("ip")).
              agg(
                  count("*").as("requests"),
                  sum(when(col("attack"), 1).otherwise(0)).as("attack_count"),
                  sum(when(col("status") >= 400, 1).otherwise(0)).as("error_count"),
                  sum(col("bytes")).as("bytes_sum")
              )

        val query = counts.writeStream.
          outputMode("update").
          trigger(Trigger.ProcessingTime("5 seconds")).
          option("checkpointLocation", "checkpoint/step5").
          foreachBatch(saveBatch _).start()

        query.awaitTermination()
    }
}
