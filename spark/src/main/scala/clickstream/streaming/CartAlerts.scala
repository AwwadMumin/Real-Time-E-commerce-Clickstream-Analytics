package clickstream.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

/** Cart-abandonment alerts. Owner: Rua'a */
object CartAlerts {

  /** TODO(Rua'a) branch feature/streaming-alerts
    *
    * - first agree on the definition: match carts to purchases (session, user, product) and pick a timeout
    *   (see docs/CONTRACTS.md, open design questions)
    * - sliding window(col("ts"), Config.AbandonWindow, Config.AbandonSlide) per category
    * - starting point: abandon_rate = 1 - purchases / carts (a raw ratio, not true abandonment)
    * - keep rows with carts >= Config.AbandonMinCarts and abandon_rate > Config.AbandonThreshold
    * - write to MongoDB Config.ColAlerts (and optionally Kafka Config.TopicAlerts)
    */
  def start(events: DataFrame): StreamingQuery = ???
}
