"""Names used by the Python parts (producer and dashboard). See docs/CONTRACTS.md.

The Spark jobs have the same names in spark/src/main/scala/clickstream/common/Config.scala:
change both files in the same PR, with everyone's approval.
"""
import os

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # dotenv is optional
    pass

# --- Kafka ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_EVENTS = "clickstream.events"
TOPIC_ALERTS = "clickstream.alerts"

# --- MongoDB -------------------------------------------------------------
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "clickstream")
COL_WINDOW_METRICS = "window_metrics"
COL_TOP_PRODUCTS = "top_products"
COL_ALERTS = "alerts"
COL_EVENTS_CLEAN = "events_clean"
COL_PDS_EVAL = "pds_evaluation"
