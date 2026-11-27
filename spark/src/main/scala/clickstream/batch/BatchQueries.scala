
package clickstream.batch

import clickstream.common.{
  Config,
  EventSchema,
  SparkSessionFactory
}

import org.apache.spark.sql.{DataFrame, SparkSession}

import org.apache.spark.sql.functions.{
  coalesce,
  col,
  lit,
  regexp_replace,
  to_timestamp
}

/** Spark SQL analytical queries over MongoDB or CSV.
  * Owner: Najeh
  */
object BatchQueries {

  val Queries: Seq[(String, String)] = Seq(

    // Query 1: Funnel by category
    "funnel_by_category" ->
      """SELECT category,
        |       SUM(CASE WHEN event_type = 'view'
        |           THEN 1 ELSE 0 END) AS views,
        |       SUM(CASE WHEN event_type = 'cart'
        |           THEN 1 ELSE 0 END) AS carts,
        |       SUM(CASE WHEN event_type = 'purchase'
        |           THEN 1 ELSE 0 END) AS purchases,
        |       ROUND(
        |         SUM(CASE WHEN event_type = 'purchase'
        |             THEN 1 ELSE 0 END)
        |         / NULLIF(
        |             SUM(CASE WHEN event_type = 'view'
        |                 THEN 1 ELSE 0 END), 0
        |           ), 4
        |       ) AS view_to_purchase
        |FROM events
        |GROUP BY category
        |ORDER BY views DESC
        |LIMIT 20""".stripMargin,

    // Query 2: Hourly activity trends
    "hourly_trends" ->
      """SELECT DATE_TRUNC('hour', ts) AS hour,
        |       SUM(CASE WHEN event_type = 'view'
        |           THEN 1 ELSE 0 END) AS views,
        |       SUM(CASE WHEN event_type = 'cart'
        |           THEN 1 ELSE 0 END) AS carts,
        |       SUM(CASE WHEN event_type = 'purchase'
        |           THEN 1 ELSE 0 END) AS purchases
        |FROM events
        |WHERE ts IS NOT NULL
        |GROUP BY DATE_TRUNC('hour', ts)
        |ORDER BY hour ASC""".stripMargin,

    // Query 3: Conversion funnel by brand
    "funnel_by_brand" ->
      """WITH brand_counts AS (
        |  SELECT COALESCE(brand, 'unknown') AS brand,
        |         SUM(CASE WHEN event_type = 'view'
        |             THEN 1 ELSE 0 END) AS views,
        |         SUM(CASE WHEN event_type = 'cart'
        |             THEN 1 ELSE 0 END) AS carts,
        |         SUM(CASE WHEN event_type = 'purchase'
        |             THEN 1 ELSE 0 END) AS purchases
        |  FROM events
        |  GROUP BY COALESCE(brand, 'unknown')
        |)
        |SELECT brand,
        |       views,
        |       carts,
        |       purchases,
        |       ROUND(carts / NULLIF(views, 0), 4)
        |           AS view_to_cart,
        |       ROUND(purchases / NULLIF(carts, 0), 4)
        |           AS cart_to_purchase,
        |       ROUND(purchases / NULLIF(views, 0), 4)
        |           AS view_to_purchase
        |FROM brand_counts
        |ORDER BY views DESC, brand ASC
        |LIMIT 20""".stripMargin,

    // Query 4: Revenue by price band
    "revenue_by_price_band" ->
      """SELECT /*+ BROADCAST(b) */
        |       b.price_band,
        |       COUNT(e.price) AS purchases,
        |       ROUND(
        |         COALESCE(
        |           SUM(CAST(e.price AS DECIMAL(18, 2))),
        |           0
        |         ), 2
        |       ) AS revenue
        |FROM price_bands b
        |LEFT JOIN events e
        |  ON e.price >= b.min_price
        |  AND (
        |    b.max_price IS NULL
        |    OR e.price < b.max_price
        |  )
        |  AND e.event_type = 'purchase'
        |GROUP BY b.band_order, b.price_band
        |ORDER BY b.band_order ASC""".stripMargin
  )

  /** Small dimension table for price ranges. */
  def createPriceBands(spark: SparkSession): DataFrame = {

    import spark.implicits._

    Seq(
      (1, "0-50",    0.0, Some(50.0)),
      (2, "50-100",  50.0, Some(100.0)),
      (3, "100-250", 100.0, Some(250.0)),
      (4, "250-500", 250.0, Some(500.0)),
      (5, "500+",    500.0, Option.empty[Double])
    ).toDF(
      "band_order",
      "price_band",
      "min_price",
      "max_price"
    )
  }

  /** Both sources return ts and category columns. */
  def loadEvents(
      spark: SparkSession,
      csvPath: Option[String]
  ): DataFrame = {

    val events = csvPath match {

      case Some(path) =>

        spark.read
          .option("header", value = true)
          .option("inferSchema", value = true)
          .csv(path)
          .withColumn(
            "ts",
            to_timestamp(
              regexp_replace(
                col("event_time").cast("string"),
                " UTC",
                ""
              ),
              EventSchema.TimeFormat
            )
          )

      case None =>

        spark.read
          .format("mongodb")
          .option("database", Config.MongoDb)
          .option("collection", Config.ColEventsClean)
          .load()
          .withColumn(
            "ts",
            col("event_time").cast("timestamp")
          )
    }

    events.withColumn(
      "category",
      coalesce(col("category_code"), lit("unknown"))
    )
  }

  /** Register source and dimension views. */
  def registerViews(
      spark: SparkSession,
      events: DataFrame
  ): Unit = {

    events.createOrReplaceTempView("events")

    createPriceBands(spark)
      .createOrReplaceTempView("price_bands")
  }

  def main(args: Array[String]): Unit = {

    val csvPath = args.toList match {

      case Nil => None

      case "--csv" :: path :: Nil => Some(path)

      case _ =>
        sys.error("usage: BatchQueries [--csv <path>]")
    }

    val spark =
      SparkSessionFactory.create("clickstream-batch")

    try {

      val events = loadEvents(spark, csvPath)

      registerViews(spark, events)

      Queries.foreach { case (name, sql) =>

        println(s"\n=== $name ===")

        spark.sql(sql).show(truncate = false)
      }

    } finally {

      spark.stop()
    }
  }
}
