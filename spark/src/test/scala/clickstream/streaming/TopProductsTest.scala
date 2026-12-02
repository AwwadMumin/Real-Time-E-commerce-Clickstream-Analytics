package clickstream.streaming

import java.sql.Timestamp
import org.scalatest.funsuite.AnyFunSuite

class TopProductsTest extends AnyFunSuite {

  private val minute = 60000L
  private val windowMs = 10 * minute

  private def product(start: Long, id: Long, views: Long): TopProducts.ProductTotal = {

    TopProducts.ProductTotal(new Timestamp(start), id, views)
  }

  private def rank(rows: Seq[TopProducts.ProductTotal], k: Int = 10): Seq[TopProducts.TopDoc] = {

    TopProducts.rankSorted(
      rows.iterator,
      epsilon = 0.001,
      delta = 0.01,
      k = k,
      windowMs = windowMs
    ).toList
  }

  test("empty input produces no documents") {

    assert(rank(Seq.empty).isEmpty)
  }
  test("product counts are added to CMS") {

    val docs = rank(
      Seq(
        product(0L, 1L, 12L),
        product(0L, 2L, 5L)
      )
    )

    assert(docs.size == 1)

    assert(
      docs.head.top ==
        Seq(
          TopProducts.ProductCount(1L, 12L),
          TopProducts.ProductCount(2L, 5L)
        )
    )
  }
  test("top products are ordered by estimated views") {

    val docs = rank(
      Seq(
        product(0L, 1L, 3L),
        product(0L, 2L, 15L),
        product(0L, 3L, 8L)
      )
    )
    assert(
      docs.head.top.map(_.product_id) ==
        Seq(2L, 3L, 1L)
    )
  }
  test("only the top ten products are returned") {

    val rows = (1L to 12L).map { id =>
      product(0L, id, id)
    }
    val docs = rank(rows)
    assert(docs.head.top.size == 10)
    assert(docs.head.top.map(_.product_id) == (12L to 3L by -1L).toList)
  }
  test("different windows have independent sketches") {

    val docs = rank(
      Seq(product(0L, 1L, 10L), product(windowMs, 1L, 4L)))
    assert(docs.size == 2)
    assert(docs.head.top.head.est_views == 10L)
    assert(docs(1).top.head.est_views == 4L)
  }
  test("replaying finalized counts gives identical results") {

    val rows = Seq(
      product(0L, 1L, 20L),
      product(0L, 2L, 10L)
    )
    val first = rank(rows)
    val replay = rank(rows)

    assert(first == replay)
  }
  test("document id is stable for the same window") {

    val first = rank(
      Seq(product(0L, 1L, 5L))
    ).head

    val second = rank(
      Seq(product(0L, 1L, 7L))
    ).head

    assert(first._id == second._id)
    assert(
      first._id == "1970-01-01T00:00:00Z"
    )
  }
  test("document matches the MongoDB contract") {
    val doc = rank(Seq(product(0L, 7L, 42L))).head
    assert(doc.window_end.getTime - doc.window_start.getTime == windowMs)
    assert(doc.top == Seq(TopProducts.ProductCount(7L, 42L)))
    assert(doc.cms == TopProducts.CmsInfo(2719, 5))
  }
}
