package streaming

import scala.util.hashing.MurmurHash3

class CountMinSketch(val width: Int, val depth: Int) {
    // depth rows, each row has width counters, all start at 0
    private val table = Array.ofDim[Long](depth, width)

    // which counter does this key use in row r? (each row uses its own hash)
    // Return the position of a counter inside one row of the table.
    private def column(key: String, row: Int): Int = Math.floorMod(MurmurHash3.stringHash(key, row), width)

    // Add 1 to one counter in every row
    def add(key: String): Unit = {
        var r = 0
        while (r < depth) {
            val counterPosition = column(key, r)

            //table(1)(4) -> the counter at row 1, column 4, for example 3
            table(r)(counterPosition) += 1
            r += 1
        }
    }

    // Take the smallest of the depth counters (the least polluted one)
    def estimate(key: String): Long = {
        var best = Long.MaxValue
        var r = 0
        while(r < depth) {
            best = math.min(best, table(r)(column(key, r)))
            r += 1
        }

        best
    }

    def memoryBytes: Long = width.toLong * depth * 8
}

object CountMinSketch {
    // width = ceil(e/epsilon)
    // depth = ceil(ln(1/delta))

    def widthFor(epsilon: Double): Int = math.ceil(math.E / epsilon).toInt
    def depthFor(delta: Double): Int = math.ceil(math.log(1.0/delta)).toInt

    def apply(epsilon: Double, delta: Double): CountMinSketch = new CountMinSketch(widthFor(epsilon), depthFor(delta))
}