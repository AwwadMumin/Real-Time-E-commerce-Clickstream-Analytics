package clickstream.streaming

import java.sql.Timestamp
import java.time.Instant
import clickstream.common.Config
import clickstream.pds.CountMinSketch

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

object TopProducts {

  case class ProductCount(product_id: Long, est_views: Long)

  case class CmsInfo(width: Int, depth: Int)

  case class TopDoc(_id: String, window_start: Timestamp, window_end: Timestamp, top: Seq[ProductCount], cms: CmsInfo)

  case class WindowTop(windowStartMs: Long, top: Seq[(Long, Long)], width: Int, depth: Int)

  case class ProductTotal(window_start: Timestamp, product_id: Long, views: Long)

  private def millis(interval: String): Long = interval.trim.split("\\s+") match {

      case Array(n, unit) if unit.startsWith("minute") => n.toLong * 60000L

      case Array(n, unit) if unit.startsWith("second") => n.toLong * 1000L

      case Array(n, unit) if unit.startsWith("hour") => n.toLong * 3600000L

      case _ => sys.error(s"Unsupported interval: $interval")
    }

  def toDoc(top: WindowTop, windowMs: Long): TopDoc =
    TopDoc(_id = Instant.ofEpochMilli(top.windowStartMs).toString,
      window_start = new Timestamp(top.windowStartMs),
      window_end = new Timestamp(top.windowStartMs + windowMs),
      top = top.top.map { case (product, views) => ProductCount(product, views)},
      cms = CmsInfo(top.width, top.depth)
    )

  def aggregateViews(events: DataFrame): DataFrame = {

    events.filter(col("event_type") === "view" && col("product_id").isNotNull && col("event_id").isNotNull)
      .groupBy(window(col("ts"), Config.MetricsWindow), col("product_id"))
      .agg(count(lit(1)).alias("views"))
      .select(
        col("window.start").alias("window_start"),
        col("product_id"),
        col("views")
      )
  }
  def rankSorted(rows: Iterator[ProductTotal], epsilon: Double, delta: Double, k: Int, windowMs: Long): Iterator[TopDoc] = {

    val input = rows.buffered

    new Iterator[TopDoc] {
      override def hasNext: Boolean = input.hasNext

      override def next(): TopDoc = {

        if (!hasNext) {
          throw new NoSuchElementException("No more windows")
        }

        val start =
          input.head.window_start.getTime

        val sketch =
          new CountMinSketch(epsilon, delta, k)

        while (input.hasNext && input.head.window_start.getTime == start)
        {
          val row = input.next()
          sketch.add(row.product_id, row.views
          )
        }
        val result = WindowTop(windowStartMs = start, top = sketch.top, width = sketch.width, depth = sketch.depth)
        toDoc(result, windowMs)
      }
    }
  }
  def start(events: DataFrame): StreamingQuery = {
    val windowMs = millis(Config.MetricsWindow)

    val epsilon = Config.CmsEpsilon
    val delta = Config.CmsDelta
    val k = Config.TopK

    val counts = aggregateViews(events)

    counts
      .writeStream
      .queryName("top_products")
      .outputMode("append")
      .option(
        "checkpointLocation",
        s"${Config.CheckpointRoot}/top_products_v2"
      )
      .foreachBatch { (batch: DataFrame, batchId: Long) => val spark = batch.sparkSession

          import spark.implicits._
          val docs = batch
            .repartition(col("window_start"))
            .sortWithinPartitions(col("window_start"), col("product_id"))
            .as[ProductTotal]
            .mapPartitions { rows =>rankSorted(rows, epsilon, delta, k, windowMs)}
        MongoSink.write(docs.toDF(), Config.ColTopProducts)

      }
      .start()
  }
}
