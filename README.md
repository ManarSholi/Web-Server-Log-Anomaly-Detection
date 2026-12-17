# Web-server Log Anomaly Detection

Finds IP addresses in a stream of web-server requests.
Kafka + Spark Structured Streaming (Scala) + Count-Min Sketch + MongoDB + Streamlit.

## Start Kafka and MongoDB
docker compose up -d
Create the topic (3 partitions):
docker exec pro-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic web-requests --partitions 3 --replication-factor 1
