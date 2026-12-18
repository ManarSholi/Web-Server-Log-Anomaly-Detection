package producer

import java.io.PrintWriter
import java.nio.file.{Files, Paths}

object SampleWriter {
    def main(args: Array[String]): Unit = {
        val count = if (args.length > 0) args(0).toInt else 1000
        val path = if (args.length > 1) args(1) else "data/sample.jsonl"

        val parent = Paths.get(path).toAbsolutePath.getParent
        Files.createDirectories(parent)

        // 9 normal requests, then 1 attack request, again and again
        val attackers = Generator.attackers(3)
        val out = new PrintWriter(path, "UTF-8")
        try {
            for (i <- 1 to count) {
                val request =
                    if (i % 10 == 0) Generator.attackRequest(attackers((i / 10) % attackers.length))
                    else Generator.normalRequest()
                out.println(request.toJson)
            }
        } finally {
            out.close()
        }
        println(s"Wrote $count requests to $path")
    }
}