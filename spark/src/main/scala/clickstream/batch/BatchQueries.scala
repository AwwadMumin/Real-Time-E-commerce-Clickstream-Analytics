package clickstream.batch

import clickstream.common.{Config, EventSchema, SparkSessionFactory}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{coalesce, col, lit, regexp_replace, to_timestamp}

/** Spark SQL analytical queries over MongoDB. Owner: Najeh
  *
  * Run from spark/:  sbt "runMain clickstream.batch.BatchQueries"
  *
  * Reads Config.ColEventsClean, registers it as the `events` view and runs the queries below.
  * While streaming is not ready, develop against the sample:
  *   sbt "runMain clickstream.batch.BatchQueries --csv data/sample/events_sample.csv"
  */
object BatchQueries {

  val Queries: Seq[(String, String)] = Seq(
    // DONE as an example
    "funnel_by_category" ->
      """SELECT category,
        |       SUM(CASE WHEN event_type = 'view'     THEN 1 ELSE 0 END) AS views,
        |       SUM(CASE WHEN event_type = 'cart'     THEN 1 ELSE 0 END) AS carts,
        |       SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
        |       ROUND(SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END)
        |             / NULLIF(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END), 0), 4) AS view_to_purchase
        |FROM events
        |GROUP BY category
        |ORDER BY views DESC
        |LIMIT 20""".stripMargin
    // TODO(Najeh): hourly trend (views/purchases per hour)
    // TODO(Najeh): funnel by brand (top 20 brands)
    // TODO(Najeh): revenue by price band (join with a small price-band dimension DataFrame)
  )

  /** Both sources return the same columns, including `ts` and `category`. */
  def loadEvents(spark: SparkSession, csvPath: Option[String]): DataFrame = {
    val events = csvPath match {
      case Some(path) =>
        spark.read
          .option("header", value = true)
          .option("inferSchema", value = true)
          .csv(path)
          .withColumn("ts",
            to_timestamp(regexp_replace(col("event_time"), " UTC", ""), EventSchema.TimeFormat))
      case None =>
        spark.read.format("mongodb")
          .option("database", Config.MongoDb)
          .option("collection", Config.ColEventsClean)
          .load()
          .withColumn("ts", col("event_time").cast("timestamp"))
    }
    events.withColumn("category", coalesce(col("category_code"), lit("unknown")))
  }

  def main(args: Array[String]): Unit = {
    val csvPath = args.toList match {
      case Nil                  => None
      case "--csv" :: path :: Nil => Some(path)
      case _                    => sys.error("usage: BatchQueries [--csv <path>]")
    }

    val spark = SparkSessionFactory.create("clickstream-batch")
    loadEvents(spark, csvPath).createOrReplaceTempView("events")
    Queries.foreach { case (name, sql) =>
      println(s"\n=== $name ===")
      spark.sql(sql).show(truncate = false)
    }
    spark.stop()
  }
}
