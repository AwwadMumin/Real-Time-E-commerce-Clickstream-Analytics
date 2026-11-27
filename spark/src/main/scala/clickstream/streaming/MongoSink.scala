package clickstream.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

/** One place that writes a streaming DataFrame to MongoDB. Owner: Rua'a */
object MongoSink {

  /** TODO(Rua'a) branch feature/streaming-clean-sink
    *
    * - writeStream.format("mongodb")
    * - options "database" -> Config.MongoDb, "collection" -> collection
    * - checkpointLocation s"${Config.CheckpointRoot}/$checkpointName"
    * - outputMode("append")
    * - make writes idempotent (unique document keys, e.g. inside foreachBatch),
    *   so a replayed batch does not duplicate documents
    * - events_clean stores event_time as a date (use the `ts` column)
    */
  def start(df: DataFrame, collection: String, checkpointName: String): StreamingQuery = ???
}
