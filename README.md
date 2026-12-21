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

## Data Sample
data/sample.jsonl is a sample of the generated Apache-style logs (1,000 events).
Create a new one with sbt "runMain producer.SampleWriter 1000 data/sample.jsonl"


## Run the Spark stream
Needs the containers (`docker compose up -d`) and the producer running.
sbt "runMain streaming.StreamApp"

In IntelliJ: run `streaming.StreamApp` and add the VM options from `build.sbt` (`run / javaOptions`).
Every 5 seconds it prints the number of rows of the micro-batch, the offsets per partition and 5 rows.
The checkpoint folder `checkpoint/step4` stores Spark's position in the Kafka topic.

## Windows and MongoDB
Run: sbt "runMain streaming.WindowApp"   (Kafka and MongoDB must be running)
Indexes (once, in mongosh, database weblogs):
    db.window_counts.createIndex({ window_start: 1, ip: 1 })
    db.alerts.createIndex({ window_start: 1, ip: 1 })

• Run order: WindowApp, then SketchApp, then the producer.
• Results appear after about one minute.
• Mongo runs on host port 27018 and the database is weblogs.


### Steps to run APP:
1. Delete the sketch folder in checkpoint/sketch 
2. run:
   cd "D:\Scala\Web Server Log Anomaly Detection"
   docker compose up -d
   docker ps
3. Run WindowApp
4. Run SketchApp
5. Run the Producer
6. Start the Dashboard
   cd "D:\Scala\Web Server Log Anomaly Detection\dashboard"
   .venv\Scripts\Activate.ps1
   streamlit run app.py

7. Open http://localhost:8501
8. Mongo Express (http://localhost:8081, database weblogs). 
9. Access Mongo collection:
   docker exec -it pro-mongo mongosh weblogs
