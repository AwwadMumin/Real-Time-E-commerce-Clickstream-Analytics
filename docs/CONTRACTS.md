# Contracts — the interfaces between our parts

Each part only talks to the others through what is written here. If you need to change something
in this file, open a PR and get **all three** approvals first, then update the code in the same PR.

Names are defined in two places, one per language:

| Language | Used by | File |
| --- | --- | --- |
| Scala | streaming, pds, batch | `spark/src/main/scala/clickstream/common/Config.scala` |
| Python | producer, dashboard | `common/config.py` |

A name that appears in both files must be changed in both. **Never hard-code names** — use these files.

## 1. Kafka

| Topic | Producer | Consumer | Key | Partitions |
| --- | --- | --- | --- | --- |
| `clickstream.events` | `producer/` | `streaming/` | `user_id` (string) | 3 |
| `clickstream.alerts` | `streaming/` | `dashboard/` (optional) | alert id `<window_start>_<category>` | 1 |

Every alert is written to MongoDB `alerts` and to this topic as JSON (`window_start`, `window_end`, `category`, `carts`, `purchases`, `abandon_rate`, `created_at`). Kafka delivery is at-least-once, so after a retry the same key can appear twice.

Bootstrap servers: `localhost:9092` from your machine, `kafka:29092` from inside Docker.

## 2. Event message (value of `clickstream.events`, UTF-8 JSON)

```json
{
  "event_id": "9f1c2b...",
  "event_time": "2019-10-01 00:00:04",
  "event_type": "view",
  "product_id": 1004237,
  "category_id": 2053013555631882655,
  "category_code": "electronics.smartphone",
  "brand": "apple",
  "price": 1081.98,
  "user_id": 535871217,
  "user_session": "c6bd7419-0748-4c56-95b4-8cec9ff8b80d"
}
```

Rules:
- `event_time` is the **original** dataset time, format `yyyy-MM-dd HH:mm:ss`, UTC. Streaming uses it as event time (not arrival time).
- `event_type` ∈ `view | cart | purchase` (the dataset also has `remove_from_cart` in some months — the producer drops it).
- `category_code` and `brand` may be `null`. Streaming maps a null `category_code` to `"unknown"`.
- `event_id` = SHA-1 of `user_session|event_time|event_type|product_id` (first 16 hex chars). Used for de-duplication.

The Spark schema for this message is `EventSchema.scala`; the producer's field list is `common/schema.py`.

## 3. Streaming parameters (`Config.scala`)

| Name | Value | Used for |
| --- | --- | --- |
| `Watermark` | `5 minutes` | all windowed queries |
| `MetricsWindow` | `10 minutes` tumbling | category metrics, top products |
| `AbandonWindow` / `AbandonSlide` | `30 minutes` / `5 minutes` | cart-abandonment alerts |
| `AbandonThreshold` / `AbandonMinCarts` | `0.70` / `50` | alert rule |

## 4. MongoDB (database `clickstream`)

### `window_metrics` — written by `streaming/`
```json
{ "window_start": ISODate, "window_end": ISODate, "category": "electronics.smartphone",
  "views": 1520, "carts": 210, "purchases": 31,
  "distinct_users_hll": 870 }
```

### `top_products` — written by `streaming/` using the `pds/` CMS
```json
{ "window_start": ISODate, "window_end": ISODate,
  "top": [ { "product_id": 1004237, "est_views": 412 }, ... ],   // 10 items, CMS estimate
  "cms": { "width": 2719, "depth": 5 } }
```

### `alerts` — written by `streaming/`
```json
{ "window_start": ISODate, "window_end": ISODate, "category": "computers.notebook",
  "carts": 120, "purchases": 18, "abandon_rate": 0.85, "created_at": ISODate }
```

### `events_clean` — written by `streaming/` (raw cleaned events, used by `batch/`)
Same fields as the event message, `event_time` stored as ISODate, null `category_code` → `"unknown"`.

### `pds_evaluation` — written by `pds/Evaluation.scala`
```json
{ "structure": "HLL", "params": { "rsd": 0.02 }, "window_start": ISODate,
  "key": "electronics.smartphone", "approx": 870, "exact": 884,
  "rel_error": 0.0158, "memory_bytes": 2048, "time_ms": 12.4 }
```

## 5. Code conventions

- Scala 2.12, Spark 3.5.1, Java 17. Run jobs from `spark/`: `sbt "runMain clickstream.streaming.StreamingJob"`.
- Get a Spark session only through `SparkSessionFactory.create(appName)`.
- Python 3.10+ for the producer and dashboard, run from the repo root.
- Every streaming query has its own checkpoint under `checkpoints/<job_name>/` at the repo root (git-ignored).
  Delete it only to restart that query from scratch; replayed data can be written twice.

## 6. Open design questions

Agree on these together before implementing the part they affect.

| Topic | Question |
| --- | --- |
| Alert topic name | The code uses `clickstream.alerts`; the proposal says `alerts`. Confirm the name |
| Cart abandonment | Implemented as the raw ratio `1 - purchases / carts` inside each 30-minute window (`CartAlerts`). It does not match a purchase to its own cart. On the 5M sample, 22 windows exceed 70% with at least 50 carts. Change it only if the team decides to match carts and purchases by session |
| Event identity | `event_id` is a fingerprint, so two identical legitimate events collide. Document the limitation or improve it |
| Top products | Each window's sketch is kept in driver memory between micro-batches, so after a restart the windows that were still open start from empty sketches and can rank too low until they close. To rebuild, delete `checkpoints/top_products` and replay the topic. Persisting the sketches would remove this limit |
| Distinct visitors | The proposal mentions both 10-minute windows and hourly counts. Hourly counts need their own window |
