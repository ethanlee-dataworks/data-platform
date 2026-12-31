package io.revelly.udf

import org.apache.spark.sql.api.java.UDF2

/** Similarity of two token lists written as "12|334|5". Plain functions, no Spark. */
object Tokens {
  private def split(s: String): Array[String] = if (s.isEmpty) Array.empty else s.split('|')

  /** Number of distinct tokens found in both. */
  def overlap(a: String, b: String): Int = split(a).toSet.intersect(split(b).toSet).size

  /** Length of the longest common subsequence: tokens found in both, in the same order. */
  def lcs(a: String, b: String): Int = {
    val (left, right) = (split(a), split(b))
    val best = new Array[Int](right.length + 1)
    var i = 0
    while (i < left.length) {
      var diagonal = 0
      var j = 0
      while (j < right.length) {
        val above = best(j + 1)
        best(j + 1) = if (left(i) == right(j)) diagonal + 1 else math.max(above, best(j))
        diagonal = above
        j += 1
      }
      i += 1
    }
    best(right.length)
  }
}

// What Spark calls. Integer, not Int: null in, null out.
class TokenOverlap extends UDF2[String, String, Integer] {
  override def call(a: String, b: String): Integer = if (a == null || b == null) null else Tokens.overlap(a, b)
}

class TokenLcs extends UDF2[String, String, Integer] {
  override def call(a: String, b: String): Integer = if (a == null || b == null) null else Tokens.lcs(a, b)
}
