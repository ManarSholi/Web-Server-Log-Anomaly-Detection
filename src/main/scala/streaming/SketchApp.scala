package streaming

import java.sql.Timestamp
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import scala.collection.mutable


// one IP inside a result document
case class TopIp(ip: String, exact: Long, estimate: Long)

// one document of sketch_results = one window x one sketch size
case class SketchRow(
  _id: String,
  window_start: Timestamp,
  window_end: Timestamp,
  epsilon: Double,
  delta: Double,
  width: Int,
  depth: Int,
  memory_bytes: Long,
  requests: Long,
  exact_total: Long,
  exact_ips: Long,
  avg_rel_error: Double,
  avg_rel_error_top10: Double,
  max_abs_error: Long,
  add_ms: Double,
  exact_ms: Double,
  top_ips: Seq[TopIp]
)

object SketchApp {
    // --- settings ---
    val timeCol = "request_time"
    val delta = 0.02 // 98% sure the error bound holds -> depth 4
    val epsilons = Seq(0.01, 0.003, 0.001, 0.0003) // 4 sizes from small to big
    val windowMs = 10000L // same 10-second windows as WindowApp
    val waitMs = 30000L // 20s watermark + 10s, so WindowApp has finished writing

    // all the sketches of ONE window (one per size)
    class OpenWindow {
        val sketches: Seq[CountMinSketch] = epsilons.map(e => CountMinSketch(e, delta))
        val addNanos: Array[Long] = new Array[Long](epsilons.size)
        var requests: Long = 0L
    }

    private val open = mutable.Map[Long, OpenWindow]() // window start (ms) -> its sketches

    private var maxRequestMs = 0L // newest request time seen so far

    // The exact counts, written by WindowApp (consumer 1), read back with Spark
    def readExact(spark: SparkSession, windowStart: Timestamp): DataFrame = spark.read
      .format("mongodb")
      .option("connection.uri", WindowApp.mongoUri)
      .option("database", WindowApp.dbName)
      .option("collection", "window_counts")
      .load()
      .filter(col("window_start") === lit(windowStart))
      .select(col("ip"), col("requests").cast("long").as("requests"))

    def saveRows(df: DataFrame): Unit = WindowApp.writeToMongo(df, "sketch_results")


    // A window is finished -> compare every sketch with the exact counts
    def flush(spark: SparkSession, ws: Long): Unit = {
        import spark.implicits._
        val w = open.remove(ws).get
        val start = new Timestamp(ws)
        val end = new Timestamp(ws + windowMs)

        // Exact counts, with SparkSQL, biggest first
        val t0 = System.nanoTime()
        readExact(spark = spark, windowStart = start).createOrReplaceTempView("exact_counts")
        val exact = spark.sql("SELECT ip, requests FROM exact_counts ORDER BY requests DESC")
          .collect()
          .map(r => (r.getString(0), r.getLong(1)))

        val exactMs = (System.nanoTime() - t0) / 1e6
        if (exact.isEmpty) {
            println(s" window ${start.toInstant}: no exact rows found, skipped")
            return
        }

        val top10 = exact.take(10)
        val exactTotal = exact.map(_._2).sum
        val stamp = DateTimeFormatter.ofPattern("yyyyMMddHHmmss")
          .withZone(ZoneOffset.UTC).format(start.toInstant)

        val result = epsilons.indices.map { i =>
            val sketch = w.sketches(i)
            val errors = exact.map {
                case (ip, n) => (sketch.estimate(ip) - n).toDouble / n
            }

            val topError = top10.map {
                case (ip, n) => (sketch.estimate(ip) - n).toDouble / n
            }

            val maxAbsolute = exact.map {
                case (ip, n) => sketch.estimate(ip) - n
            }.max

            SketchRow(
                _id = s"${stamp}_eps${epsilons(i)}",
                window_start = start,
                window_end = end,
                epsilon = epsilons(i),
                delta = delta,
                width = sketch.width,
                depth = sketch.depth,
                memory_bytes = sketch.memoryBytes,
                requests = w.requests,
                exact_total = exactTotal,
                exact_ips = exact.length.toLong,
                avg_rel_error = errors.sum / errors.length, // EQUATION: average = sum of the errors / number of IPs
                avg_rel_error_top10 = topError.sum / topError.length, // same average, only for the 10 IPs with the most requests
                max_abs_error = maxAbsolute,
                add_ms = w.addNanos(i) / 1e6, // EQUATION: milliseconds = nanoseconds / 1,000,000
                exact_ms = exactMs,
                top_ips = top10.map { case (ip, n) => TopIp(ip, n, sketch.estimate(ip)) }.toSeq
            )
        }

        saveRows(result.toDF())

        println(s"   window ${start.toInstant}  requests=${w.requests}  exact_total=$exactTotal  ips=${exact.length}")
        result.foreach { r =>
            println(f"     eps=${r.epsilon}%-7s width=${r.width}%-6d memory=${r.memory_bytes}%-8d " +
              f"avg_err=${r.avg_rel_error}%8.4f  top10_err=${r.avg_rel_error_top10}%8.4f  add_ms=${r.add_ms}%7.2f")
        }
    }

    // ---- called once per micro-batch ----
    def processBatch(batch: DataFrame, batchId: Long): Unit = {
        val spark = batch.sparkSession
        val rows = batch.filter(col(timeCol).isNotNull).select(col("ip"), col(timeCol)).collect()

        // 1) put every request into the sketches of its window
        val limit = maxRequestMs - waitMs // windows ending before this are already closed
        var late = 0
        val byWindow = rows.groupBy { r =>
            val t = r.getTimestamp(1).getTime
            t - Math.floorMod(t, windowMs)
        }
        for ((ws, rs) <- byWindow) {
            if (ws + windowMs <= limit) late += rs.length // too late: its window was already compared
            else {
                val w = open.getOrElseUpdate(ws, new OpenWindow)
                val ips = rs.map(_.getString(0))
                for (i <- epsilons.indices) {
                    val t0 = System.nanoTime()
                    ips.foreach(w.sketches(i).add)
                    w.addNanos(i) += System.nanoTime() - t0
                }
                w.requests += ips.length
            }
        }
        if (rows.nonEmpty) maxRequestMs = math.max(maxRequestMs, rows.map(_.getTimestamp(1).getTime).max)

        // 2) compare the windows that are finished
        val ready = open.keys.filter(ws => ws + windowMs <= maxRequestMs - waitMs).toSeq.sorted
        println(s"=== Sketch batch $batchId: ${rows.length} requests, ${open.size} open windows, " +
          s"${ready.size} finished, $late late ===")
        ready.foreach(ws => flush(spark, ws))
    }

    def main(args: Array[String]): Unit = {
        val spark = KafkaSource.session("SketchApp")
        val requests = KafkaSource.requests(spark)

        val query = requests.writeStream
          .trigger(Trigger.ProcessingTime("5 seconds"))
          .option("checkpointLocation", "checkpoint/sketch")
          .foreachBatch(processBatch _)
          .start()

        query.awaitTermination()
    }
}
