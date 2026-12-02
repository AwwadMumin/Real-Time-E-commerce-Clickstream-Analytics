package clickstream.streaming

import java.sql.Timestamp
import java.time.Instant

import clickstream.common.Config
import clickstream.pds.CountMinSketch
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, window}
import org.apache.spark.sql.streaming.StreamingQuery

import scala.collection.mutable

/** Top-k most viewed products of every 10-minute window, estimated with our Count-Min Sketch.
  * Owners: Rua'a + Najeh
  *
  * A window spans many micro-batches, so its sketch is kept on the driver between batches and every batch adds
  * its counts to it. The top-k of each window touched by a batch is written (and overwritten by the next
  * batch), so the dashboard sees the ranking grow while the window is open.
  *
  * Limit: the sketches live in memory only. After a restart the windows that were still open start from empty
  * sketches, so their ranking can be too low until they close. Closed windows are not affected. To rebuild
  * everything, delete checkpoints/top_products and replay the Kafka topic from the start.
  */
object TopProducts {

  case class ProductCount(product_id: Long, est_views: Long)
  case class CmsInfo(width: Int, depth: Int)
  case class TopDoc(_id: String, window_start: Timestamp, window_end: Timestamp, top: Seq[ProductCount], cms: CmsInfo)

  case class WindowTop(windowStartMs: Long, top: Seq[(Long, Long)], width: Int, depth: Int)

  /** One sketch per open window. `update` takes (window start in ms, product id, views) triples. */
  class WindowedTopK(epsilon: Double, delta: Double, k: Int, windowMs: Long, watermarkMs: Long) {
    private val sketches = mutable.Map.empty[Long, CountMinSketch]
    private var closedUpTo = Long.MinValue // windows ending at or before this are closed

    def openWindows: Int = sketches.size

    /** Adds the counts and returns the current top-k of every window they touched, oldest first. */
    def update(counts: Seq[(Long, Long, Long)]): Seq[WindowTop] = {
      val touched = mutable.SortedSet.empty[Long]
      counts.foreach { case (start, product, views) =>
        if (start + windowMs > closedUpTo) { // a closed window never takes new data
          sketches.getOrElseUpdate(start, new CountMinSketch(epsilon, delta, k)).add(product, views)
          touched += start
        }
      }
      val tops = touched.toSeq.map { start =>
        val sketch = sketches(start)
        WindowTop(start, sketch.top, sketch.width, sketch.depth)
      }
      if (counts.nonEmpty) {
        // the newest event time seen is the end of the newest window; the watermark trails it
        closedUpTo = math.max(closedUpTo, counts.map(_._1).max + windowMs - watermarkMs)
        sketches.keys.filter(_ + windowMs <= closedUpTo).toList.foreach(sketches.remove)
      }
      tops
    }
  }

  private def millis(interval: String): Long = interval.trim.split("\\s+") match {
    case Array(n, unit) if unit.startsWith("minute") => n.toLong * 60000L
    case Array(n, unit) if unit.startsWith("second") => n.toLong * 1000L
    case Array(n, unit) if unit.startsWith("hour")   => n.toLong * 3600000L
    case _ => sys.error(s"unsupported interval: $interval")
  }

  def toDoc(top: WindowTop, windowMs: Long): TopDoc = TopDoc(
    _id = Instant.ofEpochMilli(top.windowStartMs).toString,
    window_start = new Timestamp(top.windowStartMs),
    window_end = new Timestamp(top.windowStartMs + windowMs),
    top = top.top.map { case (product, views) => ProductCount(product, views) },
    cms = CmsInfo(top.width, top.depth)
  )

  def start(events: DataFrame): StreamingQuery = {
    val windowMs = millis(Config.MetricsWindow)
    val state = new WindowedTopK(Config.CmsEpsilon, Config.CmsDelta, Config.TopK, windowMs, millis(Config.Watermark))

    events
      .filter(col("event_type") === "view" && col("product_id").isNotNull)
      .writeStream
      .outputMode("append")
      .option("checkpointLocation", s"${Config.CheckpointRoot}/top_products")
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val counts = batch
          .groupBy(window(col("ts"), Config.MetricsWindow).getField("start").alias("window_start"), col("product_id"))
          .count()
          .collect()
          .toSeq
          .map(row => (row.getTimestamp(0).getTime, row.getLong(1), row.getLong(2)))

        val docs = state.update(counts).map(toDoc(_, windowMs))
        if (docs.nonEmpty) {
          val spark = batch.sparkSession
          import spark.implicits._
          MongoSink.write(docs.toDF(), Config.ColTopProducts)
        }
      }
      .start()
  }
}
