package producer

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.util.Random

object Generator {
  private val random = new Random()
  private val dateTimeFormatter = DateTimeFormatter.
    ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").
    withZone(ZoneOffset.UTC)

  val normalIps: Array[String] = Array.tabulate(5000)(i => s"192.168.${i / 250}.${i % 250 + 1}")
  private val urls: Array[String] = Array("/", "/index.html", "/products", "/cart", "/search?q=shoes", "/about", "/api/items")

  private val statuses = Array(200, 200, 200, 200, 200, 200, 200, 304, 404, 500)

  def now(): String = dateTimeFormatter.format(Instant.now())

  def normalRequest(): LogRequest = LogRequest(
    ip = normalIps(random.nextInt(normalIps.length)),
    timestamp = now(),
    method = "GET",
    url = urls(random.nextInt(urls.length)),
    statusCode = statuses(random.nextInt(statuses.length)),
    answerSize = 200 + random.nextInt(5000),
    isAttack = false
  )

  def attackers(n: Int): Array[String] = random.
    shuffle((1 to 254).toList).
    take(n).
    map(i => s"201.0.113.$i").
    toArray

  def attackRequest(ip: String): LogRequest = LogRequest(
    ip = ip,
    timestamp = now(),
    method = "POST",
    url = "/login",
    statusCode = 401,
    answerSize = 150 + random.nextInt(100),
    isAttack = true
  )
}
