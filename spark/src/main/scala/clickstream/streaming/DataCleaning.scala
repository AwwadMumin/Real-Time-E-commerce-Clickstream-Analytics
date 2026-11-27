package clickstream.streaming

import clickstream.common.EventSchema
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Parsing, cleaning and de-duplication. Owner: Rua'a */
object DataCleaning {

  /** Raw Kafka records -> typed, cleaned events with an event-time column `ts`. (DONE) */
  def parse(raw: DataFrame): DataFrame =
    raw.select(from_json(col("value").cast("string"), EventSchema.Schema).alias("e"))
      .select("e.*")
      .withColumn("ts", to_timestamp(col("event_time"), EventSchema.TimeFormat))
      .withColumn("category", coalesce(col("category_code"), lit("unknown")))
      .filter(col("ts").isNotNull && col("event_type").isNotNull)

  /** TODO(Rua'a) branch feature/streaming-clean-sink
    *
    * - withWatermark("ts", Config.Watermark)
    * - dropDuplicatesWithinWatermark("event_id")
    *   (plain dropDuplicates("event_id") never removes old state, so it keeps growing)
    * - set the watermark here only; the queries that read this result do not set it again
    *
    * The result feeds every other query and the events_clean collection.
    */
  def deduplicate(events: DataFrame): DataFrame = ???
}
