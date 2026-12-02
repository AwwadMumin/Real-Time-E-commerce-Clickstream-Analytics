
package clickstream.batch

import clickstream.common.SparkSessionFactory
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class BatchQueriesTest
    extends AnyFunSuite
    with BeforeAndAfterAll {

  private lazy val spark =
    SparkSessionFactory.create("BatchQueriesTest")

  override protected def afterAll(): Unit = {
    try {
      spark.stop()
    } finally {
      super.afterAll()
    }
  }

  // Create synthetic events with known results
  private def sampleEvents(): DataFrame = {

    import spark.implicits._

    Seq(
      ("2019-10-01 00:10:00", "view",
        "electronics", "apple", 50.0),

      ("2019-10-01 00:20:00", "view",
        "electronics", "apple", 50.0),

      ("2019-10-01 00:25:00", "cart",
        "electronics", "apple", 50.0),

      ("2019-10-01 00:30:00", "purchase",
        "electronics", "apple", 50.0),

      ("2019-10-01 01:10:00", "view",
        "electronics", "samsung", 500.0),

      ("2019-10-01 01:20:00", "purchase",
        "electronics", "samsung", 500.0),

      ("2019-10-01 01:30:00", "purchase",
        "clothing", "nike", 100.0)

    ).toDF(
      "event_time",
      "event_type",
      "category",
      "brand",
      "price"
    ).withColumn(
      "ts",
      to_timestamp(
        col("event_time"),
        "yyyy-MM-dd HH:mm:ss"
      )
    )
  }

  // Execute a query by its name
  private def runQuery(name: String): DataFrame = {

    BatchQueries.registerViews(
      spark,
      sampleEvents()
    )

val sql = BatchQueries.Queries.toMap.apply(name)
    spark.sql(sql)
  }

  // Test 1
  test("all four analytical queries exist") {

    val names = BatchQueries.Queries
      .map(_._1)
      .toSet

    assert(names == Set(
      "funnel_by_category",
      "hourly_trends",
      "funnel_by_brand",
      "revenue_by_price_band"
    ))
  }

  // Test 2
  test("category funnel counts events correctly") {

    val result = runQuery("funnel_by_category")
      .filter(col("category") === "electronics")
      .first()

    assert(result.getAs[Long]("views") == 3L)
    assert(result.getAs[Long]("carts") == 1L)
    assert(result.getAs[Long]("purchases") == 2L)

    assert(
      math.abs(
        result.getAs[Double]("view_to_purchase") -
        0.6667
      ) < 0.0001
    )
  }

  // Test 3
  test("hourly trends group events correctly") {

    val result = runQuery("hourly_trends")
      .collect()

    assert(result.length == 2)

    assert(result(0).getAs[Long]("views") == 2L)
    assert(result(0).getAs[Long]("carts") == 1L)
    assert(result(0).getAs[Long]("purchases") == 1L)

    assert(result(1).getAs[Long]("views") == 1L)
    assert(result(1).getAs[Long]("carts") == 0L)
    assert(result(1).getAs[Long]("purchases") == 2L)
  }

  // Test 4
  test("brand funnel calculates conversion ratios") {

    val result = runQuery("funnel_by_brand")
      .filter(col("brand") === "apple")
      .first()

    assert(result.getAs[Long]("views") == 2L)
    assert(result.getAs[Long]("carts") == 1L)
    assert(result.getAs[Long]("purchases") == 1L)

    assert(result.getAs[Double]("view_to_cart") == 0.5)

    assert(result.getAs[Double]("cart_to_purchase") == 1.0)

    assert(result.getAs[Double]("view_to_purchase") == 0.5)
  }

  // Test 5
  test("zero denominator returns null") {

    val result = runQuery("funnel_by_brand")
      .filter(col("brand") === "nike")
      .first()

    assert(result.getAs[Long]("views") == 0L)

    assert(result.isNullAt(
      result.fieldIndex("view_to_cart")
    ))

    assert(result.isNullAt(
      result.fieldIndex("view_to_purchase")
    ))

    assert(result.isNullAt(
      result.fieldIndex("cart_to_purchase")
    ))
  }

  // Test 6
  test("price band boundaries are correct") {

    val result = runQuery("revenue_by_price_band")
      .collect()
      .map(row =>
        row.getAs[String]("price_band") -> row
      )
      .toMap

    assert(result("0-50")
      .getAs[Long]("purchases") == 0L)

    assert(result("50-100")
      .getAs[Long]("purchases") == 1L)

    assert(result("100-250")
      .getAs[Long]("purchases") == 1L)

    assert(result("500+")
      .getAs[Long]("purchases") == 1L)
  }

  // Test 7
  test("revenue includes purchases only") {

    val revenue = runQuery("revenue_by_price_band")
      .agg(sum(col("revenue")))
      .first()
      .getDecimal(0)

    assert(
      revenue.compareTo(
        new java.math.BigDecimal("650.00")
      ) == 0
    )
  }

  // Test 8
  test("empty price bands are included") {

    val result = runQuery("revenue_by_price_band")

    assert(result.count() == 5L)

    val emptyBand = result
      .filter(col("price_band") === "250-500")
      .first()

    assert(
      emptyBand.getAs[Long]("purchases") == 0L
    )

    assert(
      emptyBand.getAs[java.math.BigDecimal]("revenue")
        .compareTo(java.math.BigDecimal.ZERO) == 0
    )
  }
}
