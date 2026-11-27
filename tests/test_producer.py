from producer.producer import make_event_id, to_event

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
