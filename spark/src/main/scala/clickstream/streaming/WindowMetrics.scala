package clickstream.streaming

import clickstream.common.Config
import clickstream.pds.HyperLogLog
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

object WindowMetrics {

  def start(events: DataFrame): StreamingQuery = {

    val metrics = events
      .groupBy(
        window(col("ts"), Config.MetricsWindow),
        col("category")
      )
      .agg(
        sum(when(col("event_type") === "view", 1)
          .otherwise(0)).alias("views"),

        sum(when(col("event_type") === "cart", 1)
          .otherwise(0)).alias("carts"),

        sum(when(col("event_type") === "purchase", 1)
          .otherwise(0)).alias("purchases"),

        HyperLogLog.approxDistinct("user_id", Config.HllRsd)
          .alias("distinct_users_hll")
      )
      .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("category"),
        col("views"),
        col("carts"),
        col("purchases"),
        col("distinct_users_hll")
      )
      .withColumn("_id",
        concat_ws("_",
          col("window_start").cast("string"),
          col("category")
        )
      )

    MongoSink.start(
      metrics,
      Config.ColWindowMetrics,
      "window_metrics"
    )
  }
}
