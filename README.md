# Web-server Log Anomaly Detection

Finds IP addresses in a stream of web-server requests.
Kafka + Spark Structured Streaming (Scala) + Count-Min Sketch + MongoDB + Streamlit.

## Start Kafka and MongoDB
docker compose up -d
Create the topic (3 partitions):
docker exec pro-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic web-requests --partitions 3 --replication-factor 1

## Run the producer
Open the project in IntelliJ (sbt project, JDK 21), or use sbt:
sbt "runMain producer.Producer --rate 500"

Options: --rate (requests per second, 500 to 5000), --duration (seconds, 0 = forever),
--burst-rate (default 3000), --dry-run (print only, no Kafka).
Type a and Enter while it runs to start a 10-second attack burst.
