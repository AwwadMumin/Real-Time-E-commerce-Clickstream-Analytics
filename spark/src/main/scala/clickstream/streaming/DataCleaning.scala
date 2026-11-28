package clickstream.streaming

import clickstream.common.{Config, EventSchema}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataCleaning {

  def parse(raw: DataFrame): DataFrame =
    raw
      .select(
        from_json(
          col("value").cast("string"),
          EventSchema.Schema
        ).alias("e")
      )
      .select("e.*")
      .withColumn(
        "ts",
        to_timestamp(col("event_time"), EventSchema.TimeFormat)
      )
      .withColumn(
        "category",
        coalesce(col("category_code"), lit("unknown"))
      )
      .filter(
        col("ts").isNotNull &&
          col("event_type").isNotNull &&
          col("event_id").isNotNull &&
          length(trim(col("event_id"))) > 0
      )

  def deduplicate(events: DataFrame): DataFrame =
    events
      .withWatermark("ts", Config.Watermark)
      .dropDuplicatesWithinWatermark("event_id")
}
