package ps.nnu.smartpath.cms

import java.io.{ByteArrayOutputStream, DataOutputStream}

final class CmsAggregator(width: Int, depth: Int, seed: Int) extends Serializable {

  // Simple CMS table (int counts) for demo. For production you can move to Long.
  private val table: Array[Array[Int]] = Array.fill(depth, width)(0)

  // A simple hash (not cryptographic). Replace with Murmur3/xxHash if you want.
  private def hash(s: String, i: Int): Int = {
    val h = (seed * 31 + i * 131) ^ s.hashCode
    (h & 0x7fffffff)
  }

  def add(key: String): Unit = {
    var i = 0
    while (i < depth) {
      val idx = hash(key, i) % width
      table(i)(idx) = table(i)(idx) + 1
      i += 1
    }
  }

  def toBytes: Array[Byte] = {
    val baos = new ByteArrayOutputStream()
    val dos = new DataOutputStream(baos)

    dos.writeInt(width)
    dos.writeInt(depth)
    dos.writeInt(seed)

    var i = 0
    while (i < depth) {
      var j = 0
      while (j < width) {
        dos.writeInt(table(i)(j))
        j += 1
      }
      i += 1
    }

    dos.flush()
    baos.toByteArray
  }
}
