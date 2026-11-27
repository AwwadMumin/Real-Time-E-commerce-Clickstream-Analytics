package clickstream.pds

/** Approximate vs exact: error, memory, time. Owner: Najeh
  *
  * Run from spark/:  sbt "runMain clickstream.pds.Evaluation"
  */
object Evaluation {

  /** TODO(Najeh) branch feature/pds-evaluation
    *
    * Each step is its own function; results go to MongoDB Config.ColPdsEval.
    *
    * 1. hllVsExact, rsd = 0.01, 0.02, 0.05
    *    per category per window: approx_count_distinct(user_id, rsd) vs countDistinct(user_id)
    *    -> rel_error, time_ms, memory_bytes (HyperLogLog.memoryBytes)
    *
    * 2. cmsVsExact, epsilon = 0.01, 0.001, 0.0001
    *    per window: CountMinSketch top-10 vs groupBy(product_id).count() top-10
    *    -> top-10 precision, mean relative error, memory_bytes, time_ms
    *    exact-memory baseline: distinct product_ids x (8-byte key + 8-byte count)
    *
    * 3. Error-vs-memory plots for the report: drawn from pds_evaluation
    *    (dashboard or a Python script) and saved in docs/report/figures/.
    *
    * Input: MongoDB Config.ColEventsClean (or the data/sample CSV while streaming is not ready).
    */
  def main(args: Array[String]): Unit = ???
}
