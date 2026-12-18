package producer

object Hello {
  def main(args: Array[String]): Unit = {
    val e = LogRequest("192.168.0.1", "2026-12-17T20:00:00.000Z", "GET", "/index.html", 200, 512, false)
    println(e.toJson)

    for (_ <- 1 to 3) println(Generator.normalRequest().toJson)
    val attackers = Generator.attackers(3)
    println(attackers.mkString(", "))
    println(Generator.attackRequest(attackers(1)).toJson)
    println(Generator.normalIps.length)
  }
}