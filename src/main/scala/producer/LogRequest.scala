package producer

case class LogRequest(
                     ip: String,
                     timestamp: String,
                     method: String,
                     url: String,
                     statusCode: Int,
                     answerSize: Int,
                     isAttack: Boolean
                   ) {
  def toJson: String =
    s"""{
       |"ip": "$ip",
       |"timestamp": "$timestamp",
       |"method": "$method",
       |"url": "$url",
       |"status": $statusCode,
       |"bytes": $answerSize,
       |"attack": $isAttack
       |}""".stripMargin
}
