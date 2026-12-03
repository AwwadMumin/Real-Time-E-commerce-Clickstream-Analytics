from producer.producer import Delivery, due_after, make_event_id, to_event

ROW = {
    "event_time": "2019-10-01 00:00:04 UTC",
    "event_type": "view",
    "product_id": "1004237",
    "category_id": "2053013555631882655",
    "category_code": "",
    "brand": "apple",
    "price": "1081.98",
    "user_id": "535871217",
    "user_session": "c6bd7419-0748-4c56-95b4-8cec9ff8b80d",
}


def test_to_event_matches_contract():
    e = to_event(ROW)
    assert e["event_time"] == "2019-10-01 00:00:04"
    assert e["category_code"] is None
    assert e["product_id"] == 1004237 and e["price"] == 1081.98
    assert len(e["event_id"]) == 16


def test_drops_unknown_event_types():
    assert to_event({**ROW, "event_type": "remove_from_cart"}) is None


def test_event_id_is_deterministic():
    r = {**ROW, "event_time": "2019-10-01 00:00:04"}
    assert make_event_id(r) == make_event_id(dict(r))


def test_fixed_rate_ignores_event_time_gaps():
    assert due_after(sent=3000, elapsed_event_time=999.0, speedup=600, rate=1000) == 3.0


def test_speedup_scales_event_time():
    assert due_after(sent=3000, elapsed_event_time=600.0, speedup=600, rate=None) == 1.0
    assert due_after(sent=3000, elapsed_event_time=600.0, speedup=0, rate=None) == 0.0


def test_delivery_counts_confirmed_and_failed_sends():
    d = Delivery()
    d.ok(None)
    d.ok(None)
    d.error(RuntimeError("timeout"))
    assert (d.delivered, d.failed) == (2, 1)
    assert str(d.first_error) == "timeout"
