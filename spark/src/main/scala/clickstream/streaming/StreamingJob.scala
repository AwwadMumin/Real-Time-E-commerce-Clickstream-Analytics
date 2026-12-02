package clickstream.streaming

import clickstream.common.{Config, SparkSessionFactory}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.StreamingQuery

object StreamingJob {

  def readKafka(spark: SparkSession): DataFrame =
    spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", Config.KafkaBootstrap)
      .option("subscribe", Config.TopicEvents)
      .option("startingOffsets", "earliest")
      // a backlog is read in slices, so a batch never grows beyond what the driver can collect
      .option("maxOffsetsPerTrigger", "50000")
      .load()

  def debugConsole(events: DataFrame): StreamingQuery =
    events.select("event_id", "ts", "event_type", "category",
        "product_id", "user_id")
      .writeStream.format("console")
      .option("truncate", value = false)
      .option("numRows", 5)
      .outputMode("append")
      .start()

  def main(args: Array[String]): Unit = {

    val spark = SparkSessionFactory.create("clickstream-streaming")

    val events = DataCleaning.parse(readKafka(spark))

    val clean = DataCleaning.deduplicate(events)

    debugConsole(clean)

    MongoSink.start(clean, Config.ColEventsClean, "events_clean")
    WindowMetrics.start(clean)
    TopProducts.start(clean)
    CartAlerts.start(clean)

    spark.streams.awaitAnyTermination()
  }
}
