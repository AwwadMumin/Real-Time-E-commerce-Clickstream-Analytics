package clickstream.streaming

import clickstream.common.Config
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

object MongoSink {

  /** Upserts the rows by their `_id` column. Writing the same batch twice leaves one document per id. */
  def write(df: DataFrame, collection: String): Unit =
    df.write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", Config.MongoUri)
      .option("database", Config.MongoDb)
      .option("collection", collection)
      .option("operationType", "replace")
      .option("idFieldList", "_id")
      .option("upsertDocument", "true")
      .save()

  def start(
             df: DataFrame,
             collection: String,
             checkpointName: String
           ): StreamingQuery = {

    df.writeStream
      .outputMode("append")
      .option(
        "checkpointLocation",
        s"${Config.CheckpointRoot}/$checkpointName"
      )
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        val output = if (collection == Config.ColEventsClean) {
          batchDF
            .filter(col("event_id").isNotNull)
            .withColumn("_id", col("event_id"))
            .withColumn("event_time", col("ts"))
            .withColumn("category_code", col("category"))
            .drop("ts", "category")
        } else {
          batchDF
        }

        write(output, collection)
      }
      .start()
  }
}
