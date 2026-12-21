package producer

import com.mongodb.client.MongoClients
import org.bson.Document

// Watches the "control" document in MongoDB.
// The dashboard button "Inject attack burst" writes a NEW number into burst_id.
// When this watcher sees a new number, it calls onBurst().
object ControlWatcher {

    def start(onBurst: () => Unit): Unit = {
        val control = MongoClients.create(streaming.WindowApp.mongoUri)
            .getDatabase(streaming.WindowApp.dbName)
            .getCollection("control")

    // read the current burst_id (0 if the document does not exist yet)
    def burstId(): Long = {
        val doc = control.find(new Document("_id", "control")).first()
        if (doc == null) 0L
        else doc.get("burst_id") match {
            case n: java.lang.Number => n.longValue()
            case _                   => 0L
        }
    }

    val watcher = new Thread(() => {
        var seen   = try burstId() catch { case _: Exception => 0L }   // old clicks are ignored
        var warned = false
        while (true) {
            try {
                val now = burstId()
                if (now != seen) {
                    seen = now
                    println("[control] burst requested by the dashboard")
                    onBurst()
                }
                warned = false
            } catch {
                case e: Exception =>
                    if (!warned) println(s"[control] cannot read MongoDB: ${e.getMessage}")
                    warned = true
            }
            Thread.sleep(1000)
        }
    })
    watcher.setDaemon(true)   // the thread stops when the producer stops
    watcher.start()
  }
}