package clickstream.pds

import clickstream.common.{Config, SparkSessionFactory}
import clickstream.batch.BatchQueries
import clickstream.streaming.MongoSink

import org.apache.spark.sql.{DataFrame, SparkSession, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object Evaluation {

  val HourlyWindow = "1 hour"

  val HllRsds: Seq[Double] =
    Seq(0.01, 0.02, 0.05)

  val CmsEpsilons: Seq[Double] =
    Seq(0.01, 0.001, 0.0001)

  // Calculate relative error as a decimal
  def relativeError(approx: Long, exact: Long): Double = {

    if (exact == 0L) {
      require(approx == 0L, "Relative error is undefined")
      0.0
    } else {
      math.abs(approx.toDouble - exact.toDouble) /
        exact.toDouble
    }
  }

  // One warm-up and three measured executions; report the median.
  private def benchmark[A](run: => A): (A, Double) = {
    run
    val times = scala.collection.mutable.ArrayBuffer.empty[Double]
    def measure(): A = {
      val start = System.nanoTime()
      val result = run
      times += (System.nanoTime() - start) / 1000000.0
      result
    }
    measure()
    measure()
    val result = measure()
    (result, times.sorted.apply(1))
  }

  private def timedCollect(df: DataFrame): (Array[Row], Double) =
    benchmark(df.collect())

  // Prepare common evaluation input
  def prepareEvents(events: DataFrame, windowDuration: String = Config.MetricsWindow): DataFrame = {

    events
      .filter(
        col("ts").isNotNull &&
        col("event_type").isin("view", "cart", "purchase")
      )
      .withColumn(
        "category",
        coalesce(col("category"), lit("unknown"))
      )
      .withColumn("user_id", col("user_id").cast("long"))
      .withColumn("product_id", col("product_id").cast("long"))
      .withColumn(
        "window_start",
        window(
          col("ts"),
          windowDuration
        ).getField("start")
      )
      .select(
        "window_start",
        "category",
        "event_type",
        "product_id",
        "user_id"
      )
  }

  // Compare HyperLogLog against exact distinct counting
  def hllVsExact(
      spark: SparkSession,
      events: DataFrame
  ): DataFrame = {

    val users = events
      .filter(col("user_id").isNotNull)
      .select(
        "window_start",
        "category",
        "user_id"
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    try {

      // Materialize cached input before timing
      users.count()

      // Exact baseline
      val exactQuery = users
        .groupBy("window_start", "category")
        .agg(
          countDistinct("user_id").alias("exact")
        )

      val (exactRows, exactTime) =
        timedCollect(exactQuery)

      println(
        f"Exact HLL baseline time: $exactTime%.2f ms"
      )

      val exactCounts = exactRows.map { row =>

        val key = (
          row.getTimestamp(0),
          row.getString(1)
        )

        key -> row.getLong(2)

      }.toMap

      val results = HllRsds.flatMap { rsd =>

        val approxQuery = users
          .groupBy("window_start", "category")
          .agg(
            HyperLogLog
              .approxDistinct("user_id", rsd)
              .alias("approx")
          )

        val (approxRows, approxTime) =
          timedCollect(approxQuery)

        val memory =
          HyperLogLog.memoryBytes(rsd)

        println(
          f"HLL rsd=$rsd%.3f | " +
          f"memory=$memory%d bytes | " +
          f"time=$approxTime%.2f ms"
        )

        approxRows.toSeq.map { row =>

          val start = row.getTimestamp(0)
          val category = row.getString(1)
          val approx = row.getLong(2)

          val exact =
            exactCounts((start, category))

          val error =
            relativeError(approx, exact)

          (
            "HLL",
            rsd,
            start,
            category,
            approx,
            exact,
            error,
            memory,
            approxTime,
            exactTime,
            exact * 8L
          )
        }
      }

      import spark.implicits._

      results.toDF(
        "structure",
        "rsd",
        "window_start",
        "key",
        "approx",
        "exact",
        "rel_error",
        "memory_bytes",
        "time_ms",
        "exact_time_ms",
        "exact_memory_bytes"
      )
      .withColumn(
        "params",
        struct(col("rsd"))
      )
      .drop("rsd")

    } finally {

      users.unpersist()
    }
  }

  // Compare CMS against exact product counting
  def cmsVsExact(
      spark: SparkSession,
      events: DataFrame
  ): DataFrame = {

    val views = events
      .filter(
        col("event_type") === "view" &&
        col("product_id").isNotNull
      )
      .select("window_start", "product_id")
      .persist(StorageLevel.MEMORY_AND_DISK)

    try {

      views.count()

      // Exact frequency counting
      val exactQuery = views
        .groupBy("window_start", "product_id")
        .count()

      val (exactRows, exactTime) =
        timedCollect(exactQuery)

      // Exact counts per window
      val exactByWindow = exactRows
        .groupBy(_.getTimestamp(0))
        .map { case (start, rows) =>

          val frequencies = rows.map { row =>
            row.getLong(1) -> row.getLong(2)
          }.toMap

          start -> frequencies
        }

      println(
        f"Exact CMS baseline time: $exactTime%.2f ms"
      )

      // Run CMS for one epsilon configuration
      def runSketch(epsilon: Double) = {

        views
          .repartition(col("window_start"))
          .sortWithinPartitions(
            col("window_start"),
            col("product_id")
          )
          .rdd
          .mapPartitions { rows =>

            val input = rows.buffered

            new Iterator[
              (java.sql.Timestamp, Seq[(Long, Long)], Long)
            ] {

              override def hasNext: Boolean =
                input.hasNext

              override def next()
                  : (java.sql.Timestamp,
                     Seq[(Long, Long)], Long) = {

                val start =
                  input.head.getTimestamp(0)

                val cms = new CountMinSketch(
                  epsilon,
                  Config.CmsDelta,
                  Config.TopK
                )

                while (
                  input.hasNext &&
                  input.head.getTimestamp(0) == start
                ) {

                  val row = input.next()

                  cms.add(row.getLong(1))
                }

                (start, cms.top, cms.memoryBytes)
              }
            }
          }
          .collect()
      }

      val results = CmsEpsilons.flatMap { epsilon =>

        val (approxWindows, approxTime) =
          benchmark(runSketch(epsilon))

        val memory =
          new CountMinSketch(
            epsilon,
            Config.CmsDelta,
            Config.TopK
          ).memoryBytes

        println(
          f"CMS epsilon=$epsilon%.4f | " +
          f"memory=$memory%d bytes | " +
          f"time=$approxTime%.2f ms"
        )

        approxWindows.toSeq.flatMap {
          case (start, approxTop, memoryBytes) =>

            val exactCounts =
              exactByWindow(start)

            val exactTop = exactCounts.toSeq
              .sortBy { case (id, count) =>
                (-count, id)
              }
              .take(Config.TopK)

            val exactIds =
              exactTop.map(_._1).toSet

            val approxIds =
              approxTop.map(_._1).toSet

            val matches =
              exactIds.intersect(approxIds).size

            val precision =
              if (approxTop.isEmpty) 0.0
              else matches.toDouble / approxTop.size

            val meanError =
              approxTop.map {
                case (id, estimate) =>
                  relativeError(
                    estimate,
                    exactCounts(id)
                  )
              }.sum / math.max(1, approxTop.size)

            val exactMemory =
              exactCounts.size.toLong * 16L

            approxTop.map {
              case (productId, estimate) =>

                val exact =
                  exactCounts(productId)

                (
                  "CMS",
                  epsilon,
                  start,
                  productId.toString,
                  estimate,
                  exact,
                  relativeError(estimate, exact),
                  memoryBytes,
                  approxTime,
                  exactTime,
                  exactMemory,
                  precision,
                  meanError
                )
            }
        }
      }

      import spark.implicits._

      results.toDF(
        "structure",
        "epsilon",
        "window_start",
        "key",
        "approx",
        "exact",
        "rel_error",
        "memory_bytes",
        "time_ms",
        "exact_time_ms",
        "exact_memory_bytes",
        "top10_precision",
        "mean_relative_error"
      )
      .withColumn(
        "params",
        struct(col("epsilon"))
      )
      .drop("epsilon")

    } finally {

      views.unpersist()
    }
  }

  
  def main(args: Array[String]): Unit = {

    val (csvPath, writeMongo) = args.toList match {
      case Nil => (None, false)
      case "--write-mongo" :: Nil => (None, true)
      case "--csv" :: path :: Nil => (Some(path), false)
      case "--csv" :: path :: "--write-mongo" :: Nil => (Some(path), true)
      case _ => sys.error("usage: Evaluation [--csv <path>] [--write-mongo]")
    }

    require(!writeMongo || csvPath.isEmpty || Config.MongoDb.endsWith("_dev"),
      "CSV evaluation writes require a development database ending in _dev")

    val spark =
      SparkSessionFactory.create("pds-evaluation")

    try {

      val raw =
        BatchQueries.loadEvents(spark, csvPath)

      val events =
        prepareEvents(raw)

      // ==============================
      // HLL Evaluation
      // ==============================

      println("\n=== HLL vs Exact ===")

      val hllResults =
        hllVsExact(spark, events)

      hllResults.show(20, truncate = false)

      println("\n=== HLL Evaluation Summary ===")

      hllResults
        .groupBy(
          col("params.rsd").alias("rsd")
        )
        .agg(
          count(lit(1)).alias("samples"),

          round(avg("rel_error") * 100, 4)
            .alias("mean_error_pct"),

          round(max("rel_error") * 100, 4)
            .alias("max_error_pct"),

          max("memory_bytes")
            .alias("memory_bytes"),

          round(avg("time_ms"), 2)
            .alias("approx_time_ms"),

          round(avg("exact_time_ms"), 2)
            .alias("exact_time_ms"),

          round(avg("exact_memory_bytes"), 2)
            .alias("mean_exact_memory_bytes")
        )
        .orderBy("rsd")
        .show(truncate = false)

      // ==============================
      // HLL per hour (distinct visitors per category per hour)
      // ==============================

      println("\n=== HLL vs Exact, 1-hour windows ===")

      // Its own structure name, so these rows do not mix with the 10-minute ones in the dashboard
      val hourlyResults =
        hllVsExact(spark, prepareEvents(raw, HourlyWindow))
          .withColumn("structure", lit("HLL_HOURLY"))

      hourlyResults
        .groupBy(col("params.rsd").alias("rsd"))
        .agg(
          count(lit(1)).alias("samples"),
          round(avg("rel_error") * 100, 4).alias("mean_error_pct"),
          round(max("rel_error") * 100, 4).alias("max_error_pct"),
          max("memory_bytes").alias("memory_bytes"),
          round(avg("time_ms"), 2).alias("approx_time_ms"),
          round(avg("exact_time_ms"), 2).alias("exact_time_ms"),
          round(avg("exact_memory_bytes"), 2).alias("mean_exact_memory_bytes"),
          max("exact_memory_bytes").alias("max_exact_memory_bytes")
        )
        .orderBy("rsd")
        .show(truncate = false)

      // ==============================
      // CMS Evaluation
      // ==============================

      println("\n=== CMS vs Exact ===")

      val cmsResults =
        cmsVsExact(spark, events)

      cmsResults.show(20, truncate = false)

      println("\n=== CMS Evaluation Summary ===")

      cmsResults
        .select(
          col("params.epsilon").alias("epsilon"),
          col("window_start"),
          col("mean_relative_error"),
          col("top10_precision"),
          col("memory_bytes"),
          col("exact_memory_bytes"),
          col("time_ms"),
          col("exact_time_ms")
        )
        .dropDuplicates(
          "epsilon",
          "window_start"
        )
        .groupBy("epsilon")
        .agg(
          count(lit(1)).alias("windows"),

          round(avg("mean_relative_error") * 100, 4)
            .alias("mean_error_pct"),

          round(avg("top10_precision") * 100, 2)
            .alias("top10_precision_pct"),

          max("memory_bytes")
            .alias("memory_bytes"),

          round(avg("exact_memory_bytes"), 2)
            .alias("mean_exact_memory_bytes"),

          round(avg("time_ms"), 2)
            .alias("approx_time_ms"),

          round(avg("exact_time_ms"), 2)
            .alias("exact_time_ms")
        )
        .orderBy(col("epsilon").desc)
        .show(truncate = false)

      if (writeMongo) {
        // Write separately: params must contain only the relevant parameter.
        // Stable IDs identify one result per parameter, window and key.
        def saveResults(df: DataFrame): Unit = {
          val output = df.withColumn("_id", sha2(to_json(struct(
            col("structure"), col("params"), col("window_start"), col("key")
          )), 256))
          MongoSink.write(output, Config.ColPdsEval)
          println(s"Saved ${output.count()} rows to ${Config.MongoDb}.${Config.ColPdsEval}")
        }
        saveResults(hllResults)
        saveResults(hourlyResults)
        saveResults(cmsResults)
      }

    } finally {

      spark.stop()
    }
  }
}
