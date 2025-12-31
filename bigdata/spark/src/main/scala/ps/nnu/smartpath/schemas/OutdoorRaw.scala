package ps.nnu.smartpath.schemas

import org.apache.spark.sql.types._

object OutdoorRaw {
  val schema: StructType = StructType(Seq(
    StructField("event_id", StringType, nullable = false),
    StructField("device_id", StringType, nullable = false),
    StructField("user_id", StringType, nullable = true),
    StructField("event_time", StringType, nullable = false),
    StructField("ingest_time", StringType, nullable = true),
    StructField("segment_id", StringType, nullable = false),
    StructField("lat", DoubleType, nullable = false),
    StructField("lon", DoubleType, nullable = false),
    StructField("speed_mps", DoubleType, nullable = true),
    StructField("heading_deg", DoubleType, nullable = true),
    StructField("accuracy_m", DoubleType, nullable = true),
    StructField("source", StringType, nullable = true)
  ))
}
