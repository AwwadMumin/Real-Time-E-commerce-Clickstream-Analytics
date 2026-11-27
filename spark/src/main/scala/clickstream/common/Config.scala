package clickstream.common

import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._

/** Names and parameters used by the Spark jobs. See docs/CONTRACTS.md.
  *
  * Kafka and MongoDB names are repeated in common/config.py (producer and dashboard):
  * change both files in the same PR, with everyone's approval.
  */
object Config {

  /** KEY=VALUE lines of the .env file in the working directory; real env variables win. */
  private val dotenv: Map[String, String] = {
    val path = Paths.get(".env")
    if (!Files.exists(path)) Map.empty
    else Files.readAllLines(path).asScala
      .map(_.trim)
      .filter(line => !line.startsWith("#") && line.contains("="))
      .map { line =>
        val Array(key, value) = line.split("=", 2)
        key.trim -> value.trim
      }
      .toMap
  }

  private def env(name: String, default: String): String =
    sys.env.get(name).orElse(dotenv.get(name)).getOrElse(default)

  // --- Kafka -------------------------------------------------------------
  val KafkaBootstrap: String = env("KAFKA_BOOTSTRAP", "localhost:9092")
  val TopicEvents = "clickstream.events"
  val TopicAlerts = "clickstream.alerts"

  // --- MongoDB -----------------------------------------------------------
  val MongoUri: String = env("MONGO_URI", "mongodb://localhost:27017")
  val MongoDb: String = env("MONGO_DB", "clickstream")
  val ColWindowMetrics = "window_metrics"
  val ColTopProducts = "top_products"
  val ColAlerts = "alerts"
  val ColEventsClean = "events_clean"
  val ColPdsEval = "pds_evaluation"

  // --- Streaming parameters ----------------------------------------------
  val Watermark = "5 minutes"
  val MetricsWindow = "10 minutes"
  val AbandonWindow = "30 minutes"
  val AbandonSlide = "5 minutes"
  val AbandonThreshold = 0.70
  val AbandonMinCarts = 50
  val TopK = 10

  // --- Probabilistic data structures -------------------------------------
  val HllRsd = 0.02      // relative standard deviation for approx_count_distinct
  val CmsEpsilon = 0.001 // -> width = ceil(e / epsilon) = 2719
  val CmsDelta = 0.01    // -> depth = ceil(ln(1 / delta)) = 5

  /** Relative to the repository root. */
  val CheckpointRoot: String = env("CHECKPOINT_ROOT", "checkpoints")

  val SparkMaster: String = env("SPARK_MASTER", "local[*]")
}
