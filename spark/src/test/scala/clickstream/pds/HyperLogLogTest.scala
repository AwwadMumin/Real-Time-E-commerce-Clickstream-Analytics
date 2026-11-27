
package clickstream.pds

import clickstream.common.SparkSessionFactory
import clickstream.common.Config

import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class HyperLogLogTest
    extends AnyFunSuite
    with BeforeAndAfterAll {

  private lazy val spark =
    SparkSessionFactory.create("HyperLogLogTest")

  override protected def afterAll(): Unit = {
    try {
      spark.stop()
    } finally {
      super.afterAll()
    }
  }

  // ========================================
  // Memory and validation tests
  // ========================================

  test("memory for project RSD") {
    assert(
      HyperLogLog.memoryBytes(Config.HllRsd) == 4096L
    )
  }

  test("memory for RSD of 5 percent") {
    assert(HyperLogLog.memoryBytes(0.05) == 512L)
  }

  test("memory for RSD of 1 percent") {
    assert(HyperLogLog.memoryBytes(0.01) == 16384L)
  }

  test("higher precision requires more memory") {

    val highPrecision = HyperLogLog.memoryBytes(0.01)
    val lowPrecision = HyperLogLog.memoryBytes(0.05)

    assert(highPrecision > lowPrecision)
  }

  test("zero RSD is rejected") {
    intercept[IllegalArgumentException] {
      HyperLogLog.memoryBytes(0.0)
    }
  }

  test("negative RSD is rejected") {
    intercept[IllegalArgumentException] {
      HyperLogLog.memoryBytes(-0.02)
    }
  }

  test("invalid high RSD is rejected") {
    intercept[IllegalArgumentException] {
      HyperLogLog.memoryBytes(1.5)
    }
  }

  test("NaN RSD is rejected") {
    intercept[IllegalArgumentException] {
      HyperLogLog.memoryBytes(Double.NaN)
    }
  }

  // ========================================
  // Spark accuracy tests
  // ========================================

  test("duplicate users are counted once") {

    import spark.implicits._

    val events = Seq(
      101L, 102L, 101L,
      103L, 102L, 104L, 101L
    ).toDF("user_id")

    val result = events.agg(
      HyperLogLog.approxDistinct(
        "user_id", Config.HllRsd
      )
    ).first().getLong(0)

    assert(result == 4L)
  }

  test("large dataset approximation accuracy") {

    val events = spark.range(100000)
      .select(
        (col("id") % 10000).alias("user_id")
      )

    val result = events.agg(
      countDistinct("user_id").alias("exact"),
      HyperLogLog.approxDistinct(
        "user_id", Config.HllRsd
      ).alias("approx")
    ).first()

    val exact = result.getAs[Long]("exact")
    val approx = result.getAs[Long]("approx")

    val relativeError =
      math.abs(approx - exact).toDouble / exact

    println(s"Exact distinct users: $exact")
    println(s"Approximate distinct users: $approx")
    println(s"Relative error: ${relativeError * 100}%")

    assert(exact == 10000L)
    assert(relativeError <= 0.05)
  }

  test("null user IDs are ignored") {

    import spark.implicits._

    val events = Seq(
      Some(101L),
      Some(102L),
      None,
      Some(101L),
      None
    ).toDF("user_id")

    val result = events.agg(
      HyperLogLog.approxDistinct(
        "user_id", Config.HllRsd
      )
    ).first().getLong(0)

    assert(result == 2L)
  }

  test("distinct users per category") {

    import spark.implicits._

    val events = Seq(
      ("electronics", 101L),
      ("electronics", 102L),
      ("electronics", 101L),
      ("electronics", 103L),
      ("clothing", 101L),
      ("clothing", 104L),
      ("clothing", 104L)
    ).toDF("category", "user_id")

    val result = events
      .groupBy("category")
      .agg(
        HyperLogLog.approxDistinct(
          "user_id", Config.HllRsd
        ).alias("distinct_users")
      )
      .collect()
      .map(row =>
        row.getString(0) -> row.getLong(1)
      )
      .toMap

    assert(result("electronics") == 3L)
    assert(result("clothing") == 2L)
  }
}
