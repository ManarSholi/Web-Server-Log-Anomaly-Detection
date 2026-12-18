package producer

import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerRecord, RecordMetadata}

import java.util.Properties
import java.util.concurrent.atomic.AtomicLong

//--dry-run --rate 100 --duration 5

object Producer {
    // Shared between the main loop and the keyboard thread
    @volatile private var burstUntil: Long = 0L
    @volatile private var attackers: Array[String] = Array.empty

    private def startBurst(seconds: Int): Unit = {
        attackers = Generator.attackers(3)
        burstUntil = System.currentTimeMillis() + seconds * 1000L
        println(s"BURST started for $seconds s from ${attackers.mkString(", ")}")
    }

    private def createKafkaProducer(bootstrap: String): KafkaProducer[String, String] = {
        val props = new Properties()
        props.put("bootstrap.servers", bootstrap)
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
        props.put("linger.ms", "20")
        props.put("batch.size", "65536")
        props.put("max.block.ms", "10000")

        new KafkaProducer[String, String](props)
    }

    def main(args: Array[String]): Unit = {
        // Read Options
        val dryRun = args.contains("--dry-run")
        val options = args.filterNot(_ == "--dry-run").
          grouped(2).
          collect{ case Array(key, value) => key -> value }.toMap
        val rate = options.getOrElse("--rate", "500").toInt
        val burstRate = options.getOrElse("--burst-rate", "3000").toInt
        val burstSeconds = options.getOrElse("--burst-seconds", "10").toInt
        val duration = options.getOrElse("--duration", "0").toInt
        val topic = options.getOrElse("--topic", "web-requests")
        val bootstrap = options.getOrElse("--bootstrap", "localhost:9092")

        // Counters & the Kafka producer
        var sent = 0L
        val errors = new AtomicLong(0)
        val kafka: Option[KafkaProducer[String, String]] = if (dryRun) None else Some(createKafkaProducer(bootstrap))

        val onDone = new Callback {
            override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit =
                if (exception != null) errors.incrementAndGet()
        }

        var shown = 0
        def send(request: LogRequest): Unit = {
            kafka match {
                case Some(p) => p.send(new ProducerRecord[String, String](
                    topic, request.ip, request.toJson
                ), onDone)

                case None => if (shown < 5) {
                    println(request.toJson)
                    shown += 1
                }
            }

            sent += 1
        }

        // type "a" + Enter to start an attack burst
        val keyboard = new Thread(() => {
            var line = scala.io.StdIn.readLine()
            while (line != null) {
                if (line.trim == "a") startBurst(burstSeconds)
                line = scala.io.StdIn.readLine()
            }
        })

        keyboard.setDaemon(true)
        keyboard.start()

        // The main loop: one tick every 100ms
        println(s"Sending $rate requests/s to '$topic' (dry run: $dryRun). Type a + Enter for an attack burst.")

        val tickMs = 100
        val startTime = System.currentTimeMillis()
        var nextTick = System.nanoTime()
        var lastReport = startTime
        var lastSent = 0L
        var wasBursting = false

        while (duration == 0 || System.currentTimeMillis() - startTime < duration * 1000L) {
            val now = System.currentTimeMillis()
            val bursting = now < burstUntil

            for (_ <- 1 to rate / 10) send(Generator.normalRequest())

            if (bursting) {
                val a = attackers
                for (i <- 0 until burstRate / 10) send(Generator.attackRequest(a(i % a.length)))
            }

            if (wasBursting && !bursting) println("BURST ended")
            wasBursting = bursting

            if (now - lastReport >= 5000) {
                val perSecond = (sent - lastSent) * 1000 / (now - lastReport)
                println(s"sent=$sent  rate=$perSecond/s errors=${errors.get()}${if (bursting) " [BURST]" else ""}")
                lastSent = sent
                lastReport = now
            }

            nextTick += tickMs * 1000000L
            val waitMs = (nextTick - System.nanoTime()) / 1000000L
            if (waitMs > 0) Thread.sleep(waitMs)
        }

        kafka.foreach {
            p => p.flush()
            p.close()
        }
        println(s"Done. sent=$sent errors=${errors.get()}")
    }
}
