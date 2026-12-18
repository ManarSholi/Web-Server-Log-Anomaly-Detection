package streaming

import org.apache.spark.sql.SparkSession

object SparkCheck {
    def main(args: Array[String]): Unit = {
        val spark = SparkSession.builder().
            appName("spark-check").
            master("local[*]").
            getOrCreate()

        spark.sparkContext.setLogLevel("WARN")

        // make a small table of the numbers 1 to 1000 and use it
        val numbers = spark.range(1, 1001)
        println(s"Spark version: ${spark.version}")
        println(s"Rows: ${numbers.count()}")
        println(s"Sum: ${numbers.selectExpr("sum(id)").first().getLong(0)}")

        spark.stop()
    }
}
