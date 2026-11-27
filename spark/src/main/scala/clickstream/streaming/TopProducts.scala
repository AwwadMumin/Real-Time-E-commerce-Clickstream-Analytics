package clickstream.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.StreamingQuery

/** Top-k most viewed products per window. Owners: Rua'a + Najeh */
object TopProducts {

  /** TODO(Rua'a + Najeh) branch feature/streaming-top-products
    *
    * Use foreachBatch: for each micro-batch, feed view events into
    * clickstream.pds.CountMinSketch per window and write the top-k to Config.ColTopProducts.
    * A window spans several micro-batches, so its sketch has to be kept between batches
    * (decide what happens after a restart).
    *
    * Najeh owns the CMS class; Rua'a owns wiring it into the stream.
    */
  def start(events: DataFrame): StreamingQuery = ???
}
