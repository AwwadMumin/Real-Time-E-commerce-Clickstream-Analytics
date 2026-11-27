package clickstream.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

/** Metrics per category per window. Owner: Rua'a */
object WindowMetrics {

  /** TODO(Rua'a) branch feature/streaming-category-metrics
    *
    * Input: DataCleaning.deduplicate(...), which already has the watermark.
    * - groupBy(window(col("ts"), Config.MetricsWindow), col("category"))
    * - views / carts / purchases via sum(when(...))
    * - distinct_users_hll from clickstream.pds.HyperLogLog (approx_count_distinct)
    * - flatten window -> window_start, window_end
    * - write with MongoSink to Config.ColWindowMetrics, output mode "append"
    *
    * Document shape: docs/CONTRACTS.md section 4, window_metrics.
    */
  def start(events: DataFrame): StreamingQuery = ???
}
