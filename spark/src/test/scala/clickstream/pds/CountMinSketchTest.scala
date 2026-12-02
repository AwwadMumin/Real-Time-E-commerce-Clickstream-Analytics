package clickstream.pds

import org.scalatest.funsuite.AnyFunSuite
import scala.util.Random

/** Expected behaviour of CountMinSketch. Tests are canceled until the class is implemented. */
class CountMinSketchTest extends AnyFunSuite {

  private def make(eps: Double = 0.001, delta: Double = 0.01, k: Int = 10) =
    new CountMinSketch(eps, delta, topK = k)

  private def whenImplemented(body: => Unit): Unit =
    try body
    catch { case _: NotImplementedError => cancel("CountMinSketch not implemented yet") }

  private def exactCounts(items: Seq[Long]): Map[Long, Long] =
    items.groupBy(identity).map { case (item, all) => item -> all.size.toLong }

  test("dimensions") {
    val cms = make()
    assert(cms.width == 2719)
    assert(cms.depth == 5)
  }

  test("never underestimates") {
    whenImplemented {
      val cms = make()
      val rng = new Random(0)
      val items = Seq.fill(50000)((rng.nextInt(5000) + 1).toLong)
      items.foreach(cms.add(_))
      assert(exactCounts(items).forall { case (item, count) => cms.estimate(item) >= count })
    }
  }

  test("error bound mostly holds") {
    whenImplemented {
      val (eps, delta) = (0.001, 0.01)
      val cms = make(eps, delta)
      val rng = new Random(1)
      // Pareto-distributed items: a few heavy hitters and a long tail
      val items = Seq.fill(50000)(math.pow(1 - rng.nextDouble(), -1 / 1.2).toLong)
      items.foreach(cms.add(_))
      val exact = exactCounts(items)
      val violations = exact.count { case (item, count) => cms.estimate(item) > count + eps * items.size }
      assert(violations.toDouble / exact.size <= delta * 2)
    }
  }

  test("top-k matches the heavy hitters") {
    whenImplemented {
      val cms = make(k = 5)
      val heavy = Seq(1L -> 500, 2L -> 400, 3L -> 300, 4L -> 200, 5L -> 100)
        .flatMap { case (item, count) => Seq.fill(count)(item) }
      val stream = new Random(2).shuffle(heavy ++ (100L until 2100L))
      stream.foreach(cms.add(_))
      assert(cms.top.map(_._1) == Seq(1L, 2L, 3L, 4L, 5L))
    }
  }

  test("empty sketch returns zero") {
    val cms = make()

    assert(cms.estimate(101L) == 0L)
    assert(cms.top.isEmpty)
  }

  test("weighted updates") {
    val cms = make()

    cms.add(101L, 5L)
    cms.add(101L, 3L)

    assert(cms.estimate(101L) == 8L)
  }

  test("supports large and negative Long IDs") {
    val cms = make()

    cms.add(Long.MaxValue, 10L)
    cms.add(-101L, 7L)

    assert(cms.estimate(Long.MaxValue) >= 10L)
    assert(cms.estimate(-101L) >= 7L)
  }

  test("zero count does not change the sketch") {
    val cms = make()

    cms.add(101L, 0L)

    assert(cms.estimate(101L) == 0L)
    assert(cms.top.isEmpty)
  }

  test("negative count is rejected") {
    val cms = make()

    intercept[IllegalArgumentException] {
      cms.add(101L, -1L)
    }
  }

  test("top-k candidate size is bounded") {
    val cms = make(k = 5)

    (1L to 10000L).foreach(id => cms.add(id))

    assert(cms.top.size == 5)
  }

  test("counter memory calculation") {
    val cms = make()

    assert(cms.memoryBytes == 54380L)
  }

  test("counter overflow is rejected") {
    val cms = make()

    cms.add(101L, Int.MaxValue.toLong)

    intercept[IllegalArgumentException] {
      cms.add(101L)
    }

    assert(cms.estimate(101L) == Int.MaxValue.toLong)
  }

}
