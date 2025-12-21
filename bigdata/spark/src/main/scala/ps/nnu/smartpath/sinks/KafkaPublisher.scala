package ps.nnu.smartpath.sinks

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object KafkaPublisher {

  /**
   * Publish aggregated congestion counts to Kafka.
   *
   * Required columns in `countsDf`:
   * - window_start
   * - window_end
   * - segment_id
   * - event_count
   * - load_index
   * - updated_at
   */
  def publishCounts(countsDf: DataFrame, kafkaBootstrap: String, outTopic: String): Unit = {

    // Build key+value without dropping segment_id prematurely
    val kafkaDf = countsDf.select(
      col("segment_id").cast("string").as("key"),
      to_json(
        struct(
          col("window_start"),
          col("window_end"),
          col("segment_id"),
          col("event_count"),
          col("load_index"),
          col("updated_at")
        )
      ).as("value")
    )

    kafkaDf
      .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
      .write
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("topic", outTopic)
      .save()
  }
}
