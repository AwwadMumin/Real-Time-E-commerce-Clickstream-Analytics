package clickstream.streaming

import clickstream.common.SparkSessionFactory
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class CartAlertsTest extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark = SparkSessionFactory.create("CartAlertsTest")

  override protected def afterAll(): Unit = {
    try spark.stop()
    finally super.afterAll()
  }

  /** (event type, category, count) at 12:01, so every event falls into one 5-minute slice. */
  private def events(rows: (String, String, Int)*): DataFrame = {
    import spark.implicits._
    rows
      .flatMap { case (eventType, category, n) => Seq.fill(n)((eventType, category)) }
      .toDF("event_type", "category")
      .withColumn("ts", to_timestamp(lit("2019-10-01 12:01:00")))
  }

  private def alerts(df: DataFrame) = CartAlerts.alerts(df, "30 minutes", "5 minutes", minCarts = 5, threshold = 0.7)

  test("a category above the threshold with enough carts alerts in every window that holds its events") {
    val rows = alerts(events(("cart", "a", 10), ("purchase", "a", 2))).collect()

    // an instant belongs to 30 / 5 = 6 sliding windows
    assert(rows.length == 6)
    assert(rows.forall(_.getAs[String]("category") == "a"))
    assert(rows.forall(_.getAs[Long]("carts") == 10L))
    assert(rows.forall(_.getAs[Long]("purchases") == 2L))
    assert(rows.forall(_.getAs[Double]("abandon_rate") == 0.8))
  }

  test("a category that mostly buys does not alert") {
    assert(alerts(events(("cart", "b", 10), ("purchase", "b", 8))).count() == 0L)
  }

  test("a category with too few carts does not alert") {
    assert(alerts(events(("cart", "c", 3))).count() == 0L)
  }

  test("a rate exactly at the threshold does not alert") {
    assert(alerts(events(("cart", "d", 10), ("purchase", "d", 3))).count() == 0L) // 1 - 3/10 = 0.7
  }

  test("views are ignored") {
    val rows = alerts(events(("view", "a", 100), ("cart", "a", 10), ("purchase", "a", 2))).collect()

    assert(rows.forall(_.getAs[Long]("carts") == 10L))
  }

  test("the alert has the fields of docs/CONTRACTS.md") {
    val columns = alerts(events(("cart", "a", 10))).columns.toSet

    assert(Set("window_start", "window_end", "category", "carts", "purchases", "abandon_rate", "created_at", "_id")
      .subsetOf(columns))
  }

  test("the id is the same for the same window and category, so a replay overwrites") {
    val ids = alerts(events(("cart", "a", 10))).select("_id").collect().map(_.getString(0))

    assert(ids.distinct.length == ids.length)
    assert(ids.forall(_.endsWith("_a")))
  }

  test("the Kafka record has the alert id as key and the alert fields as JSON") {
    val record = CartAlerts.toKafkaRecords(alerts(events(("cart", "a", 10), ("purchase", "a", 2)))).head()
    val json = record.getString(1)

    assert(record.getString(0).endsWith("_a"))
    assert(json.contains("\"category\":\"a\""))
    assert(json.contains("\"carts\":10"))
    assert(json.contains("\"abandon_rate\":0.8"))
    assert(!json.contains("_id"))
  }
}
