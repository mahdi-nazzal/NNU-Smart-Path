package ps.nnu.smartpath.util

import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.collection.JavaConverters._

/**
 * Json utilities
 *
 *
 * - Spark itself depends on Jackson and uses it internally.
 * - We keep this utility small: parse, stringify, and safe field access.
 * - We avoid Scala 2.13 CollectionConverters to stay compatible with Scala 2.12.
 */
object Json {

  // Jackson mapper (thread-safe for read/write after configuration)
  private val mapper = new ObjectMapper()

  // ---- Parse / stringify ----

  /** Parse JSON string into a Jackson JsonNode (safe for flexible access). */
  def parseNode(json: String): JsonNode =
    mapper.readTree(json)

  /** Convert any object (Map, case-class-like JavaBeans, ObjectNode) into JSON string. */
  def stringify(value: AnyRef): String =
    mapper.writeValueAsString(value)

  /** Parse JSON string into Map[String, AnyRef]. Useful for generic metadata. */
  def parseMap(json: String): Map[String, AnyRef] = {
    val t = new TypeReference[java.util.Map[String, AnyRef]]() {}
    mapper.readValue(json, t).asScala.toMap
  }

  /** Create a new empty ObjectNode. */
  def obj(): ObjectNode =
    mapper.createObjectNode()

  // ---- Safe getters (common in streaming pipelines) ----

  def getString(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filter(!_.isNull).map(_.asText())

  def getLong(node: JsonNode, field: String): Option[Long] =
    Option(node.get(field)).filter(!_.isNull).map(_.asLong())

  def getDouble(node: JsonNode, field: String): Option[Double] =
    Option(node.get(field)).filter(!_.isNull).map(_.asDouble())

  def getBoolean(node: JsonNode, field: String): Option[Boolean] =
    Option(node.get(field)).filter(!_.isNull).map(_.asBoolean())
}
