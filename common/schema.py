"""Event message fields used by the producer. See docs/CONTRACTS.md §2.

The Spark schema is in spark/src/main/scala/clickstream/common/EventSchema.scala.
"""

EVENT_FIELDS = [
    "event_id",
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
]

EVENT_TYPES = ("view", "cart", "purchase")
