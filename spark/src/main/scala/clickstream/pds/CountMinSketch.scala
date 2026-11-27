
package clickstream.pds

import scala.collection.mutable
import scala.util.Random
import scala.util.hashing.MurmurHash3

/** Count-Min Sketch with bounded top-k tracking. */
class CountMinSketch(
    epsilon: Double,
    delta: Double,
    val topK: Int = 10,
    seed: Int = 42
) extends Serializable {

  require(epsilon > 0 && epsilon < 1,
    "epsilon must be between 0 and 1")

  require(delta > 0 && delta < 1,
    "delta must be between 0 and 1")

  require(topK > 0, "topK must be positive")

  val width: Int = math.ceil(math.E / epsilon).toInt
  val depth: Int = math.ceil(math.log(1 / delta)).toInt

  // Counter table
  private val table = Array.ofDim[Int](depth, width)

  // A different seed for each row
  private val random = new Random(seed)

  private val hashSeeds =
    Array.fill(depth)(random.nextInt())

  // Store at most topK candidate product IDs
  private val candidates =
    mutable.HashSet.empty[Long]

  // Calculate the column index for a given row
  private def hash(item: Long, row: Int): Int = {

    val low = item.toInt
    val high = (item >>> 32).toInt

    val h1 = MurmurHash3.mix(hashSeeds(row), low)
    val h2 = MurmurHash3.mix(h1, high)

    val result = MurmurHash3.finalizeHash(h2, 2)

    Math.floorMod(result, width)
  }

  // Add an item to the sketch
  def add(item: Long, count: Long = 1L): Unit = {

    require(count >= 0, "count must be non-negative")

    if (count == 0L) return

    // Check for overflow before modifying the table
    for (row <- 0 until depth) {

      val col = hash(item, row)

      require(
        count <= Int.MaxValue.toLong - table(row)(col),
        "CMS counter overflow"
      )
    }

    // Update one counter per row
    for (row <- 0 until depth) {

      val col = hash(item, row)

      table(row)(col) += count.toInt
    }

    // Update the top-k candidates
    if (!candidates.contains(item)) {

      if (candidates.size < topK) {

        candidates.add(item)

      } else {

        val smallest = candidates.minBy { id =>
          (estimate(id), id)
        }

        if (estimate(item) > estimate(smallest)) {

          candidates.remove(smallest)
          candidates.add(item)
        }
      }
    }
  }

  // Estimate the frequency of an item
  def estimate(item: Long): Long = {

    var minimum = Long.MaxValue

    for (row <- 0 until depth) {

      val col = hash(item, row)
      val value = table(row)(col).toLong

      minimum = math.min(minimum, value)
    }

    minimum
  }

  // Return candidates ordered by estimated frequency
  def top: Seq[(Long, Long)] = {

    candidates.toSeq
      .map(item => (item, estimate(item)))
      .sortBy { case (item, count) =>
        (-count, item)
      }
  }

  // Memory used by the counter table only
  def memoryBytes: Long =
    width.toLong * depth * 4

}
