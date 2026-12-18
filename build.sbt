ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version      := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "web-server-log-anomaly-detection",
    libraryDependencies += "org.apache.kafka" % "kafka-clients" % "3.8.0",
    run / fork := true,
    run / connectInput := true
  )