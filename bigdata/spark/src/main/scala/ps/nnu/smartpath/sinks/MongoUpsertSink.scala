package ps.nnu.smartpath.sinks

import com.mongodb.client.model.{ReplaceOneModel, ReplaceOptions}
import com.mongodb.client.{MongoClients, MongoCollection}
import org.bson.Document
import org.apache.spark.sql.DataFrame

import scala.collection.JavaConverters._

/**
 * Mongo upsert sink using foreachBatch.
 *
 * - We use upsert to handle late events (watermark) updating the same window.
 *
 * foreachBatch pattern is standard for arbitrary sinks.  :contentReference[oaicite:7]{index=7}
 */
object MongoUpsertSink {

  final case class MongoCfg(uri: String, db: String)

  def upsertExactAgg(df: DataFrame, cfg: MongoCfg, collectionName: String): Unit = {
    val rows = df.collect() // OK for demo; for bigger loads use df.foreachPartition with per-partition bulkWrite.
    val client = MongoClients.create(cfg.uri)
    try {
      val coll: MongoCollection[Document] = client.getDatabase(cfg.db).getCollection(collectionName)

      val models = rows.map { r =>
        val windowStart = r.getAs[java.sql.Timestamp]("window_start").toInstant.toString
        val windowEnd   = r.getAs[java.sql.Timestamp]("window_end").toInstant.toString
        val segmentId   = r.getAs[String]("segment_id")
        val count       = r.getAs[Long]("event_count")

        val id = s"$windowEnd|$segmentId"
        val doc = new Document("_id", id)
          .append("window_start", windowStart)
          .append("window_end", windowEnd)
          .append("segment_id", segmentId)
          .append("event_count", count)
          .append("updated_at", java.time.Instant.now().toString)

        new ReplaceOneModel[Document](
          new Document("_id", id),
          doc,
          new ReplaceOptions().upsert(true)
        )
      }.toList.asJava

      if (!models.isEmpty) coll.bulkWrite(models)
    } finally {
      client.close()
    }
  }

  def upsertCms(df: DataFrame, cfg: MongoCfg, collectionName: String): Unit = {
    val rows = df.collect()
    val client = MongoClients.create(cfg.uri)
    try {
      val coll = client.getDatabase(cfg.db).getCollection(collectionName)
      val models = rows.map { r =>
        val windowStart = r.getAs[java.sql.Timestamp]("window_start").toInstant.toString
        val windowEnd   = r.getAs[java.sql.Timestamp]("window_end").toInstant.toString
        val cmsBytes    = r.getAs[Array[Byte]]("cms_bytes")
        val total       = r.getAs[Long]("total_events")
        val id = windowEnd

        val doc = new Document("_id", id)
          .append("window_start", windowStart)
          .append("window_end", windowEnd)
          .append("total_events", total)
          .append("cms_bytes", cmsBytes)
          .append("updated_at", java.time.Instant.now().toString)

        new ReplaceOneModel[Document](
          new Document("_id", id),
          doc,
          new ReplaceOptions().upsert(true)
        )
      }.toList.asJava

      if (!models.isEmpty) coll.bulkWrite(models)
    } finally client.close()
  }

  def upsertLatest(df: DataFrame, cfg: MongoCfg, collectionName: String): Unit = {
    val rows = df.collect()
    val client = MongoClients.create(cfg.uri)
    try {
      val coll = client.getDatabase(cfg.db).getCollection(collectionName)
      val models = rows.map { r =>
        val segmentId = r.getAs[String]("segment_id")
        val windowEnd = r.getAs[String]("window_end")
        val count     = r.getAs[Long]("event_count")
        val loadIdx   = r.getAs[Double]("load_index")

        val doc = new Document("_id", segmentId)
          .append("segment_id", segmentId)
          .append("window_end", windowEnd)
          .append("event_count", count)
          .append("load_index", loadIdx)
          .append("updated_at", java.time.Instant.now().toString)

        new ReplaceOneModel[Document](
          new Document("_id", segmentId),
          doc,
          new ReplaceOptions().upsert(true)
        )
      }.toList.asJava

      if (!models.isEmpty) coll.bulkWrite(models)
    } finally client.close()
  }
}
