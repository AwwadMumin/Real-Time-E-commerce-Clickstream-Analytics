
package clickstream.pds

import clickstream.common.SparkSessionFactory
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class EvaluationTest
    extends AnyFunSuite
    with BeforeAndAfterAll {

  private lazy val spark =
    SparkSessionFactory.create("EvaluationTest")

  override protected def afterAll(): Unit = {
    try {
      spark.stop()
    } finally {
      super.afterAll()
    }
  }

  // Small dataset with known results
  private def sampleEvents(): DataFrame = {

    import spark.implicits._

    Seq(
      ("2019-10-01 00:01:00", "electronics", "view", 101L, 1L),
      ("2019-10-01 00:02:00", "electronics", "view", 101L, 2L),
      ("2019-10-01 00:03:00", "electronics", "view", 101L, 1L),
      ("2019-10-01 00:04:00", "electronics", "view", 102L, 3L),
      ("2019-10-01 00:05:00", "electronics", "cart", 101L, 1L),
      ("2019-10-01 00:06:00", "electronics", "purchase", 101L, 1L),
      ("2019-10-01 00:11:00", "clothing", "view", 201L, 4L),
      ("2019-10-01 00:12:00", "clothing", "view", 201L, 5L)
    ).toDF(
      "event_time",
      "category",
      "event_type",
      "product_id",
      "user_id"
    ).withColumn(
      "ts",
      to_timestamp(
        col("event_time"),
        "yyyy-MM-dd HH:mm:ss"
      )
    )
  }

  private lazy val events =
    Evaluation.prepareEvents(sampleEvents())

  private lazy val hllResults =
    Evaluation.hllVsExact(spark, events).cache()

  private lazy val cmsResults =
    Evaluation.cmsVsExact(spark, events).cache()

  // 1. Relative error
  test("relative error is calculated correctly") {

    assert(
      math.abs(
        Evaluation.relativeError(105L, 100L) - 0.05
      ) < 0.000001
    )

    assert(
      math.abs(
        Evaluation.relativeError(95L, 100L) - 0.05
      ) < 0.000001
    )
  }

  // 2. Perfect estimation
  test("equal counts produce zero error") {

    assert(
      Evaluation.relativeError(100L, 100L) == 0.0
    )
  }

  // 3. Zero exact count
  test("zero counts are handled correctly") {

    assert(
      Evaluation.relativeError(0L, 0L) == 0.0
    )

    intercept[IllegalArgumentException] {
      Evaluation.relativeError(5L, 0L)
    }
  }

  // 4. Window generation
  test("events are grouped into ten minute windows") {

    val windows = events
      .select("window_start")
      .distinct()
      .count()

    assert(windows == 2L)
  }

  // 5. HLL configurations
  test("HLL evaluates all three RSD configurations") {

    val values = hllResults
      .select(col("params.rsd"))
      .distinct()
      .collect()
      .map(_.getDouble(0))
      .toSet

    assert(
      values == Set(0.01, 0.02, 0.05)
    )
  }

  // 6. HLL exact baseline
  test("HLL exact baseline counts distinct users") {

    val rows = hllResults
      .filter(col("key") === "electronics")
      .collect()

    assert(rows.length == 3)

    assert(
      rows.forall(_.getAs[Long]("exact") == 3L)
    )
  }

  // 7. HLL memory
  test("HLL memory matches each RSD") {

    val rows = hllResults
      .select(
        col("params.rsd"),
        col("memory_bytes")
      )
      .distinct()
      .collect()

    assert(rows.length == 3)

    rows.foreach { row =>

      val rsd = row.getDouble(0)
      val memory = row.getLong(1)

      assert(
        memory == HyperLogLog.memoryBytes(rsd)
      )
    }
  }

  // 8. CMS configurations
  test("CMS evaluates all three epsilon configurations") {

    val values = cmsResults
      .select(col("params.epsilon"))
      .distinct()
      .collect()
      .map(_.getDouble(0))
      .toSet

    assert(
      values == Set(0.01, 0.001, 0.0001)
    )
  }

  // 9. Views only
  test("CMS counts views and ignores carts and purchases") {

    val rows = cmsResults
      .filter(col("key") === "101")
      .collect()

    assert(rows.length == 3)

    rows.foreach { row =>

      assert(row.getAs[Long]("exact") == 3L)

      assert(row.getAs[Long]("approx") == 3L)
    }
  }

  // 10. CMS never underestimates
  test("CMS estimates are not below exact counts") {

    val rows = cmsResults.collect()

    assert(rows.nonEmpty)

    assert(
      rows.forall { row =>

        row.getAs[Long]("approx") >=
          row.getAs[Long]("exact")
      }
    )
  }

  // 11. CMS precision
  test("CMS returns all heavy hitters in small dataset") {

    val rows = cmsResults.collect()

    assert(rows.nonEmpty)

    assert(
      rows.forall(
        _.getAs[Double]("top10_precision") == 1.0
      )
    )
  }

  // 12. CMS memory calculation
  test("CMS memory matches sketch dimensions") {

    val rows = cmsResults
      .select(
        col("params.epsilon"),
        col("memory_bytes")
      )
      .distinct()
      .collect()

    assert(rows.length == 3)

    val expected = Map(
      0.01   -> 5440L,
      0.001  -> 54380L,
      0.0001 -> 543660L
    )

    rows.foreach { row =>

      val epsilon = row.getDouble(0)
      val memory = row.getLong(1)

      assert(memory == expected(epsilon))
    }
  }

  // 13. Exact CMS memory baseline
  test("exact CMS memory uses sixteen bytes per product") {

    val rows = cmsResults
      .filter(col("key") === "101")
      .collect()

    assert(rows.length == 3)

    assert(
      rows.forall(
        _.getAs[Long]("exact_memory_bytes") == 32L
      )
    )
  }

  // 14. Execution time
  test("execution times are finite and non-negative") {

    Seq(hllResults, cmsResults).foreach { df =>

      val rows = df
        .select("time_ms", "exact_time_ms")
        .collect()

      assert(rows.nonEmpty)

      rows.foreach { row =>

        val approxTime = row.getDouble(0)
        val exactTime = row.getDouble(1)

        assert(java.lang.Double.isFinite(approxTime))
        assert(java.lang.Double.isFinite(exactTime))
        assert(approxTime >= 0.0)
        assert(exactTime >= 0.0)
      }
    }
  }

  test("events can be grouped into one hour windows") {
    val windows = Evaluation.prepareEvents(sampleEvents(), Evaluation.HourlyWindow)
      .select("window_start").distinct().count()

    assert(windows == 1L)
  }
}
