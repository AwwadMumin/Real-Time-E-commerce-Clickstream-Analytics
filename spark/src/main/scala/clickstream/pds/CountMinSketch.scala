package clickstream.pds

/** Count-Min Sketch with top-k tracking. Owner: Najeh
  *
  * Our own implementation (not df.stat.countMinSketch) because:
  *   1. it has to work inside streaming foreachBatch per window,
  *   2. we must justify width and depth in the report.
  *
  * width = ceil(e / epsilon), depth = ceil(ln(1 / delta))
  * guarantee: estimate <= true + epsilon * N with probability >= 1 - delta
  *
  * CountMinSketchTest defines the expected behaviour: make it pass.
  */
class CountMinSketch(epsilon: Double, delta: Double, val topK: Int = 10, seed: Int = 42)
    extends Serializable {

  val width: Int = math.ceil(math.E / epsilon).toInt
  val depth: Int = math.ceil(math.log(1 / delta)).toInt

  // TODO(Najeh): the depth x width counter table, the hash seeds and the top-k heap

  /** TODO(Najeh): increment one counter per row; update the top-k candidates. */
  def add(item: Long, count: Long = 1L): Unit = ???

  /** TODO(Najeh): minimum over the depth rows. */
  def estimate(item: Long): Long = ???

  /** TODO(Najeh): topK items as (item, estimate), highest first. */
  def top: Seq[(Long, Long)] = ???

  /** Counters only, assuming 4-byte ints (what we report). */
  def memoryBytes: Long = width.toLong * depth * 4
}
