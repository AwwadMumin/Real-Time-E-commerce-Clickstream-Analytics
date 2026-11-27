package clickstream.common

import org.apache.spark.sql.SparkSession

/** The only place that builds a SparkSession, so every job gets the same settings. */
object SparkSessionFactory {

  def create(appName: String): SparkSession = {
    val spark = SparkSession.builder()
      .appName(appName)
      .master(Config.SparkMaster)
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4") // small local cluster
      .config("spark.mongodb.read.connection.uri", Config.MongoUri)
      .config("spark.mongodb.write.connection.uri", Config.MongoUri)
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
