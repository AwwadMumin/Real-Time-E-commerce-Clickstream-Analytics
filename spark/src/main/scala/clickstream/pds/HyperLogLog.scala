package clickstream.pds

import org.apache.spark.sql.Column

/** Distinct counting with Spark's HyperLogLog++ (approx_count_distinct). Owner: Najeh */
object HyperLogLog {

  /** TODO(Najeh): approx_count_distinct on the column with the given rsd. */
  def approxDistinct(column: String, rsd: Double): Column = ???

  /** TODO(Najeh): register memory for this rsd, about 2^p bytes, where rsd ~ 1.04 / sqrt(2^p). */
  def memoryBytes(rsd: Double): Long = ???
}
