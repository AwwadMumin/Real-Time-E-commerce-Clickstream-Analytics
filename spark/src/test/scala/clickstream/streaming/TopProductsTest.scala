package clickstream.streaming

import org.scalatest.funsuite.AnyFunSuite

class TopProductsTest extends AnyFunSuite {

  private val minute = 60000L

  private def make(k: Int = 3) =
    new TopProducts.WindowedTopK(epsilon = 0.001, delta = 0.01, k = k, windowMs = 10 * minute, watermarkMs = 5 * minute)

  private var id = 0
  /** n view events of one product at the given time, each with its own event id. */
  private def views(ts: Long, product: Long, n: Int = 1): Seq[(Long, Long, String)] =
    Seq.fill(n) { id += 1; (ts, product, s"e$id") }

  test("counts of one window add up across micro-batches") {
    val state = make()
    state.update(1, views(0, 1, 5) ++ views(0, 2, 3))
    val tops = state.update(2, views(minute, 2, 4) ++ views(minute, 3))

    assert(tops.size == 1)
    assert(tops.head.top == Seq((2L, 7L), (1L, 5L), (3L, 1L)))
  }

  test("only the windows a batch touched are returned, oldest first") {
    val state = make()
    state.update(1, views(0, 1) ++ views(10 * minute, 1))
    val tops = state.update(2, views(10 * minute, 2))

    assert(tops.map(_.windowStartMs) == Seq(10 * minute))
  }

  test("the top list never has more than k products") {
    val state = make(k = 3)
    val tops = state.update(1, (1L to 50L).flatMap(product => views(0, product, product.toInt)))

    assert(tops.head.top.size == 3)
    assert(tops.head.top.map(_._1) == Seq(50L, 49L, 48L))
  }

  test("a window closes once the watermark passes its end, and then takes no more data") {
    val state = make()
    state.update(1, views(0, 1))
    state.update(2, views(15 * minute, 1)) // watermark 10 minutes = end of window 0
    assert(state.openWindows == 1)

    assert(state.update(3, views(0, 9, 100)).isEmpty)
    assert(state.openWindows == 1)
  }

  test("a late event inside the watermark delay is still counted") {
    val state = make()
    state.update(1, views(0, 1, 5))
    state.update(2, views(10 * minute + minute, 2)) // newest event 11 minutes, watermark 6 minutes

    val tops = state.update(3, views(9 * minute, 1, 3)) // an event from minute 9 is not late
    assert(tops.map(_.windowStartMs) == Seq(0L))
    assert(tops.head.top.head == ((1L, 8L)))
  }

  test("an event id is counted once, inside a batch and across batches") {
    val state = make()
    val same = Seq((0L, 1L, "dup"), (0L, 1L, "dup"))
    state.update(1, same)
    val tops = state.update(2, Seq((minute, 1L, "dup"), (minute, 1L, "other")))

    assert(tops.head.top == Seq((1L, 2L)))
  }

  test("a retried batch is not counted twice") {
    val state = make()
    val batch = views(0, 1, 4)
    state.update(7, batch)

    assert(state.update(7, batch).isEmpty)
    assert(state.update(8, views(0, 1)).head.top == Seq((1L, 5L)))
  }

  test("the document has the shape of docs/CONTRACTS.md") {
    val doc = TopProducts.toDoc(TopProducts.WindowTop(0L, Seq((7L, 42L)), 2719, 5), 10 * minute)

    assert(doc._id == "1970-01-01T00:00:00Z")
    assert(doc.window_end.getTime - doc.window_start.getTime == 10 * minute)
    assert(doc.top == Seq(TopProducts.ProductCount(7L, 42L)))
    assert(doc.cms == TopProducts.CmsInfo(2719, 5))
  }
}
