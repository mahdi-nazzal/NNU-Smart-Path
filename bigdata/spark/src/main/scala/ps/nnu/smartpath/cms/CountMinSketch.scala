package ps.nnu.smartpath.cms

import java.nio.ByteBuffer
import scala.util.hashing.MurmurHash3

/**
 * Count-Min Sketch (CMS)
 * - This implementation is mergeable: we can sum tables from different partitions.
 *
 * Theory reference: Cormode & Muthukrishnan (2005).
 */
final case class CountMinSketch(
                                 width: Int,
                                 depth: Int,
                                 seed: Int,
                                 table: Array[Long] // flattened: depth * width
                               ) extends Serializable {

  private def idx(row: Int, col: Int): Int = row * width + col

  private def hash(key: String, row: Int): Int = {
    val h = MurmurHash3.stringHash(key, seed ^ (row * 0x9e3779b9))
    // make non-negative
    (h & 0x7fffffff) % width
  }

  def add(key: String, inc: Long = 1L): CountMinSketch = {
    var r = 0
    while (r < depth) {
      val c = hash(key, r)
      table(idx(r, c)) += inc
      r += 1
    }
    this
  }

  def estimate(key: String): Long = {
    var r = 0
    var min = Long.MaxValue
    while (r < depth) {
      val c = hash(key, r)
      val v = table(idx(r, c))
      if (v < min) min = v
      r += 1
    }
    min
  }

  def mergeInPlace(other: CountMinSketch): CountMinSketch = {
    require(width == other.width && depth == other.depth && seed == other.seed,
      "CMS mismatch: cannot merge sketches with different parameters")
    var i = 0
    while (i < table.length) {
      table(i) += other.table(i)
      i += 1
    }
    this
  }

  def toBytes: Array[Byte] = {
    val bb = ByteBuffer.allocate(4 + 4 + 4 + 8 * table.length)
    bb.putInt(width)
    bb.putInt(depth)
    bb.putInt(seed)
    var i = 0
    while (i < table.length) { bb.putLong(table(i)); i += 1 }
    bb.array()
  }
}

object CountMinSketch {
  def empty(width: Int, depth: Int, seed: Int): CountMinSketch =
    CountMinSketch(width, depth, seed, Array.fill(depth * width)(0L))

  def fromBytes(bytes: Array[Byte]): CountMinSketch = {
    val bb = ByteBuffer.wrap(bytes)
    val w = bb.getInt()
    val d = bb.getInt()
    val s = bb.getInt()
    val arr = Array.ofDim[Long](w * d)
    var i = 0
    while (i < arr.length) { arr(i) = bb.getLong(); i += 1 }
    CountMinSketch(w, d, s, arr)
  }
}
