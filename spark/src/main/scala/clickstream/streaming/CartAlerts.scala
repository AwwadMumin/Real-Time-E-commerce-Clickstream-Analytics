package clickstream.streaming

import clickstream.common.Config
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

/** Cart-abandonment alerts. Owner: Rua'a
  *
  * A category raises an alert for a 30-minute window (sliding by 5 minutes) when it has at least 50 carts and
  * the abandonment rate is above 70%. The rate is the raw ratio `1 - purchases / carts` of the events inside
  * the window. It does not match a purchase to its own cart, and a purchase can follow a cart from an earlier
  * window, so it is an indicator, not true abandonment (docs/CONTRACTS.md, open design questions).
  */
object CartAlerts {

  def alerts(
      events: DataFrame,
      windowDuration: String = Config.AbandonWindow,
      slideDuration: String = Config.AbandonSlide,
      minCarts: Int = Config.AbandonMinCarts,
      threshold: Double = Config.AbandonThreshold
  ): DataFrame =
    events
      .filter(col("event_type").isin("cart", "purchase"))
      .groupBy(window(col("ts"), windowDuration, slideDuration), col("category"))
      .agg(
        sum(when(col("event_type") === "cart", 1).otherwise(0)).alias("carts"),
        sum(when(col("event_type") === "purchase", 1).otherwise(0)).alias("purchases")
      )
      .where(col("carts") >= minCarts)
      .withColumn("abandon_rate", lit(1.0) - col("purchases") / col("carts"))
      .where(col("abandon_rate") > threshold)
      .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("category"),
        col("carts"),
        col("purchases"),
        round(col("abandon_rate"), 3).alias("abandon_rate")
      )
      .withColumn("created_at", current_timestamp())
      .withColumn("_id", concat_ws("_", col("window_start").cast("string"), col("category")))

  def start(events: DataFrame): StreamingQuery = {
    alerts(events)
      .writeStream
      .outputMode("append")
      .option(
        "checkpointLocation",
        s"${Config.CheckpointRoot}/alerts"
      )
      .foreachBatch { (batch: DataFrame, batchId: Long) =>

        batch.persist()

        try {
          MongoSink.write(batch, Config.ColAlerts)

          batch
            .select(
              col("category").cast("string").alias("key"),
              to_json(struct(col("*"))).alias("value")
            )
            .write
            .format("kafka")
            .option(
              "kafka.bootstrap.servers",
              Config.KafkaBootstrap
            )
            .option("topic", Config.TopicAlerts)
            .save()

        } finally {
          batch.unpersist()
        }
      }
      .start()
  }

}
