package clickstream.streaming

import clickstream.common.Config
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
          .otherwise(0)).alias("purchases")
      )
      .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("category"),
        col("views"),
        col("carts"),
        col("purchases")
      )

    // Temporary console output for testing.
    // MongoDB and HLL integration will follow.

    metrics.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", false)
      .start()
  }
}
