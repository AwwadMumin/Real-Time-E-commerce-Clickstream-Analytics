package clickstream.streaming

import clickstream.common.{Config, SparkSessionFactory}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.StreamingQuery

/** Structured Streaming entry point: Kafka -> parse/clean -> windowed queries -> MongoDB.
  * Owner: Rua'a
  *
  * Run from spark/:  sbt "runMain clickstream.streaming.StreamingJob"
  *
  * Reading, parsing and one console query are wired so the pipeline runs end to end.
  * Each commented line in main is one feature branch.
  */
object StreamingJob {

  def readKafka(spark: SparkSession): DataFrame =
    spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
      .option("subscribe", Config.TopicEvents)
      .option("startingOffsets", "earliest")
      .load()

  /** Sanity check: print parsed events. Remove or disable once real queries work. */
  def debugConsole(events: DataFrame): StreamingQuery =
    events.select("ts", "event_type", "category", "product_id", "user_id")
      .writeStream.format("console")
      .option("truncate", value = false)
      .option("numRows", 5)
      .outputMode("append")
      .start()

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("clickstream-streaming")
    val events = DataCleaning.parse(readKafka(spark))

    debugConsole(events)

    // Uncomment each one as it is implemented:
    // val clean = DataCleaning.deduplicate(events)
    // MongoSink.start(clean, Config.ColEventsClean, "events_clean")
    // WindowMetrics.start(clean)
    // TopProducts.start(clean)
    // CartAlerts.start(clean)

    spark.streams.awaitAnyTermination()
  }
}
