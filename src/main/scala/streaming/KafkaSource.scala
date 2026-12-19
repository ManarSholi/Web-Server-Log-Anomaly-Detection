package streaming

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types._

object KafkaSource {
    val servers = "localhost:9092"
    val topic = "web-requests"

    val schema: StructType = new StructType().
      add("ip", StringType).
      add("timestamp", StringType).
      add("method", StringType).
      add("url", StringType).
      add("status", IntegerType).
      add("bytes", IntegerType).
      add("attack", BooleanType)

    def session(appName: String): SparkSession = SparkSession.builder().
        appName(appName).
        master("local[*]").
        config("spark.sql.shuffle.partitions", 4).
        config("spark.sql.session.timeZone", "UTC").
        getOrCreate()

    def requests(spark: SparkSession): DataFrame = {
        val raw = spark.readStream.
            format("kafka").
            option("kafka.bootstrap.servers", servers).
            option("subscribe", topic).
            option("startingOffsets", "latest").
            load()

        raw.
            select(from_json(col("value").cast("string"), schema).as("e")).
            select("e.*").
            withColumn("request_time", to_timestamp(col("timestamp"))
      )
    }
}
