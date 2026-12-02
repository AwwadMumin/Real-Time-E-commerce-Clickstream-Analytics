

package clickstream.pds

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{col, approx_count_distinct}

/** Distinct counting with Spark's HyperLogLog++. Owner: Najeh */
object HyperLogLog {

  private def validateRsd(rsd: Double): Unit = {
    require(
      rsd >= 0.001 && rsd <= 0.39,
      "rsd must be between 0.001 and 0.39"
    )
  }

  /** Estimate the number of distinct values. */
  def approxDistinct(column: String, rsd: Double): Column = {

    validateRsd(rsd)

    approx_count_distinct(col(column), rsd)
  }

  /** Theoretical register memory assuming one byte per register. */
  def memoryBytes(rsd: Double): Long = {

    validateRsd(rsd)

    val p = math.max(
      4,
      math.ceil(
        2.0 * math.log(1.04 / rsd) / math.log(2.0)
      ).toInt
    )

    1L << p
  }
}
