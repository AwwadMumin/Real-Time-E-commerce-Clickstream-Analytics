package clickstream.streaming

import org.scalatest.funsuite.AnyFunSuite

class TopProductsTest extends AnyFunSuite {

  private val minute = 60000L

  private def make(k: Int = 3) =
    new TopProducts.WindowedTopK(epsilon = 0.001, delta = 0.01, k = k, windowMs = 10 * minute, watermarkMs = 5 * minute)

  test("counts of one window add up across micro-batches") {
    val state = make()
    state.update(Seq((0L, 1L, 5L), (0L, 2L, 3L)))
    val tops = state.update(Seq((0L, 2L, 4L), (0L, 3L, 1L)))

    assert(tops.size == 1)
    assert(tops.head.top == Seq((2L, 7L), (1L, 5L), (3L, 1L)))
  }

  test("only the windows a batch touched are returned, oldest first") {
    val state = make()
    state.update(Seq((0L, 1L, 1L), (10 * minute, 1L, 1L)))
    val tops = state.update(Seq((10 * minute, 2L, 1L)))

    assert(tops.map(_.windowStartMs) == Seq(10 * minute))
    assert(state.update(Seq((10 * minute, 1L, 1L), (10 * minute, 2L, 1L))).size == 1)
  }

  test("the top list never has more than k products") {
    val state = make(k = 3)
    val tops = state.update((1L to 50L).map(product => (0L, product, product)))

    assert(tops.head.top.size == 3)
    assert(tops.head.top.map(_._1) == Seq(50L, 49L, 48L))
  }

  test("a window closes once the watermark passes it, and then takes no more data") {
    val state = make()
    state.update(Seq((0L, 1L, 1L)))
    assert(state.openWindows == 1)

    // newest event time is 20 minutes; the watermark is 15 minutes, which is after the end of window 0
    state.update(Seq((10 * minute, 1L, 1L)))
    assert(state.openWindows == 1)

    assert(state.update(Seq((0L, 9L, 100L))).isEmpty)
    assert(state.openWindows == 1)
  }

  test("a window inside the watermark delay stays open") {
    val state = make()
    state.update(Seq((0L, 1L, 1L)))
    state.update(Seq((5 * minute, 1L, 1L))) // newest event time 15 minutes, watermark 10 minutes: window 0 just closed

    val stillOpen = make()
    stillOpen.update(Seq((0L, 1L, 1L)))
    stillOpen.update(Seq((4 * minute, 1L, 1L))) // newest event time 14 minutes, watermark 9 minutes
    assert(stillOpen.openWindows == 2)
  }

  test("the document has the shape of docs/CONTRACTS.md") {
    val doc = TopProducts.toDoc(TopProducts.WindowTop(0L, Seq((7L, 42L)), 2719, 5), 10 * minute)

    assert(doc._id == "1970-01-01T00:00:00Z")
    assert(doc.window_end.getTime - doc.window_start.getTime == 10 * minute)
    assert(doc.top == Seq(TopProducts.ProductCount(7L, 42L)))
    assert(doc.cms == TopProducts.CmsInfo(2719, 5))
  }
}
