package clickstream.common

import org.apache.spark.sql.types.{DoubleType, LongType, StringType, StructField, StructType}

/** Schema of the Kafka event message. See docs/CONTRACTS.md section 2. */
object EventSchema {

  val TimeFormat = "yyyy-MM-dd HH:mm:ss"

  val Schema: StructType = StructType(Seq(
    StructField("event_id", StringType, nullable = false),
    StructField("event_time", StringType, nullable = false), // parsed to timestamp in DataCleaning
    StructField("event_type", StringType, nullable = false),
    StructField("product_id", LongType),
    StructField("category_id", LongType),
    StructField("category_code", StringType),
    StructField("brand", StringType),
    StructField("price", DoubleType),
    StructField("user_id", LongType),
    StructField("user_session", StringType)
  ))
}
