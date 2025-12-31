package ps.nnu.smartpath.jobs

import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

import ps.nnu.smartpath.schemas.OutdoorRaw
import ps.nnu.smartpath.cms.CmsAggregator
import ps.nnu.smartpath.sinks.{KafkaPublisher, MongoUpsertSink}
import ps.nnu.smartpath.sinks.MongoUpsertSink.MongoCfg

/**
 * Outdoor Congestion Streaming Job
 *
 * Reads:  Kafka mobility.outdoor.raw.v1
 * Computes (event-time):
 * - exact counts per segment per 1-minute window
 * - CMS sketch per 1-minute window (doctor requirement)
 * Writes:
 * - MongoDB: exact_agg_outdoor_1m, cms_outdoor_1m, congestion_outdoor_latest
 * - Kafka:   congestion.outdoor.1m.v1
 */
object OutdoorCongestionJob {

  private def dfIsEmpty(df: Dataset[Row]): Boolean = df.take(1).isEmpty

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("OutdoorCongestionJob")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val kafkaBootstrap  = sys.env.getOrElse("KAFKA_BOOTSTRAP", "localhost:9092")
    val inTopic         = sys.env.getOrElse("KAFKA_IN_TOPIC", "mobility.outdoor.raw.v1")
    val outTopic        = sys.env.getOrElse("KAFKA_OUT_TOPIC", "congestion.outdoor.1m.v1")

    val mongoUri        = sys.env.getOrElse("MONGO_URI", "mongodb://root:rootpass@localhost:27017")
    val mongoDb         = sys.env.getOrElse("MONGO_DB", "smartpath")

    val checkpoint      = sys.env.getOrElse("SPARK_CHECKPOINT", "spark-checkpoints/outdoor")

    val startingOffsets = sys.env.getOrElse("KAFKA_STARTING_OFFSETS", "latest")
    val failOnDataLoss  = sys.env.getOrElse("KAFKA_FAIL_ON_DATA_LOSS", "false")

    val cmsWidth = sys.env.getOrElse("CMS_WIDTH", "4096").toInt
    val cmsDepth = sys.env.getOrElse("CMS_DEPTH", "5").toInt
    val cmsSeed  = sys.env.getOrElse("CMS_SEED", "1337").toInt

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe", inTopic)
      .option("startingOffsets", startingOffsets)
      .option("failOnDataLoss", failOnDataLoss)
      .load()

    val parsed = raw
      .selectExpr("CAST(value AS STRING) as json")
      .select(from_json(col("json"), OutdoorRaw.schema).as("e"))
      .select("e.*")
      .withColumn(
        "event_ts",
        coalesce(
          to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
          to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
          to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
          to_timestamp(regexp_replace(col("event_time"), "Z$", "+00:00"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
          to_timestamp(regexp_replace(col("event_time"), "Z$", "+00:00"), "yyyy-MM-dd'T'HH:mm:ssXXX")
        )
      )
      .filter(col("event_ts").isNotNull)
      .withWatermark("event_ts", "2 minutes")

    // Exact per segment per 1-minute window
    val exact = parsed
      .groupBy(
        window(col("event_ts"), "1 minute").as("w"),
        col("segment_id")
      )
      .agg(count(lit(1)).as("event_count"))
      .select(
        col("w.start").as("window_start"),
        col("w.end").as("window_end"),
        col("segment_id"),
        col("event_count")
      )

    // CMS prep: collect segment_ids per 1-minute window
    val cmsPrep = parsed
      .groupBy(window(col("event_ts"), "1 minute").as("w"))
      .agg(
        collect_list(col("segment_id")).as("segments"),
        count(lit(1)).as("total_events")
      )
      .select(
        col("w.start").as("window_start"),
        col("w.end").as("window_end"),
        col("segments"),
        col("total_events")
      )

    // --- Stream 1: exact -> Mongo latest + Kafka publish ---
    val query = exact.writeStream
      .outputMode("update")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .foreachBatch { (batchDf: Dataset[Row], batchId: Long) =>

        if (dfIsEmpty(batchDf)) {
          println(s"[Exact] batchId=$batchId empty")
        } else {
          val mongoCfg = MongoCfg(mongoUri, mongoDb)

          val batchWithMeta = batchDf
            .withColumn("window_end_str", date_format(col("window_end"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
            .withColumn("updated_at", lit(java.time.Instant.now().toString))

          val maxRow = batchWithMeta.agg(max(col("event_count")).as("mx")).collect()(0)
          val mxAny = maxRow.getAs[Any]("mx")
          val maxCount = Option(mxAny).map(_.toString.toDouble).getOrElse(1.0).max(1.0)

          val latest = batchWithMeta
            .withColumn("window_end", col("window_end_str"))
            .withColumn("load_index", col("event_count").cast("double") / lit(maxCount))
            .select("segment_id", "window_end", "event_count", "load_index")

          // Upsert exact aggregates
          MongoUpsertSink.upsertExactAgg(
            batchDf.select(
              col("window_start"),
              col("window_end"),
              col("segment_id"),
              col("event_count")
            ),
            mongoCfg,
            "exact_agg_outdoor_1m"
          )

          // Upsert latest per segment
          MongoUpsertSink.upsertLatest(
            latest,
            mongoCfg,
            "congestion_outdoor_latest"
          )

          // Publish to Kafka for real-time stream proof
          KafkaPublisher.publishCounts(
            latest
              .withColumn("window_start", lit(null).cast("string")) // optional
              .withColumn("updated_at", lit(java.time.Instant.now().toString)),
            kafkaBootstrap,
            outTopic
          )

          println(s"[Exact] batchId=$batchId wrote latest rows=${latest.count()}")
        }
      }
      .start()

    // --- Stream 2: CMS -> Mongo ---
    val cmsQuery = cmsPrep.writeStream
      .outputMode("update")
      .option("checkpointLocation", checkpoint + "_cms")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .foreachBatch { (cmsDf: Dataset[Row], batchId: Long) =>

        if (dfIsEmpty(cmsDf)) {
          println(s"[CMS] batchId=$batchId empty")
        } else {
          val rows = cmsDf.collect().toSeq

          val outRows: Seq[Row] = rows.map { r =>
            val ws = r.getAs[java.sql.Timestamp]("window_start")
            val we = r.getAs[java.sql.Timestamp]("window_end")
            val segsAny = r.getAs[Seq[String]]("segments")
            val segments: Seq[String] = Option(segsAny).getOrElse(Seq.empty)
            val total = r.getAs[Long]("total_events")

            val cms = new CmsAggregator(cmsWidth, cmsDepth, cmsSeed)
            segments.foreach(cms.add)

            Row(ws, we, cms.toBytes, total)
          }

          val outSchema = StructType(Seq(
            StructField("window_start", TimestampType, nullable = false),
            StructField("window_end",   TimestampType, nullable = false),
            StructField("cms_bytes",    BinaryType,    nullable = false),
            StructField("total_events", LongType,      nullable = false)
          ))

          val outDf = spark.createDataFrame(spark.sparkContext.parallelize(outRows), outSchema)
          MongoUpsertSink.upsertCms(outDf, MongoCfg(mongoUri, mongoDb), "cms_outdoor_1m")

          println(s"[CMS] batchId=$batchId wrote windows=${outRows.size}")
        }
      }
      .start()

    query.awaitTermination()
    cmsQuery.awaitTermination()
  }
}
