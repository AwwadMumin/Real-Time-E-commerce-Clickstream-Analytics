# Real-Time E-commerce Clickstream Analytics

Big Data Engineering (10672333), Fall 2026 · An-Najah National University · Dr. Hamed Abdelhaq

| Member | Student ID | Section |
| --- | --- | --- |
| Mu'min Awwad (team leader) | 12113285 | Wednesday |
| Rua'a Saleh | 12220826 | Sunday |
| Najeh Hashaykeh | 12324171 | Sunday |

## 1. Introduction

Online store managers decide on promotions, pricing and restocking from yesterday's reports. While the day is
still running they cannot see which products are suddenly trending, how many distinct shoppers each category
attracts, or where shoppers add items to the cart and leave without buying. Our system answers one question
live: **what is trending right now, who is browsing, and where are we losing sales?** The intended users are
store managers and marketing teams.

Concretely, the system answers four questions: which products are viewed most in the current 10 minutes; how many
distinct visitors each category attracts; which categories lose an unusual share of carts; and how views, carts,
purchases and revenue differ by category, brand, hour and price.

## 2. Data

We use *eCommerce behavior data from multi category store* (REES46 Open CDP), published on Kaggle by Michael
Kechinov [1]. Each row is one real event of a large online store: `event_time`, `event_type` (view, cart,
purchase), `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`.

All reported results use the first 5,000,000 rows of October 2019.

| Property | Value |
| --- | --- |
| Period | 1 October 00:00 to 5 October 01:32, in time order |
| Events | 4,817,227 views, 97,452 carts, 85,321 purchases |
| Distinct | 611,800 users, 104,341 products, 123 category codes |
| Missing values | `category_code` 31.0%, `brand` 13.9% |
| Fully identical rows | 2,940 |
| Unique events by our event id | 4,997,060 |

The proposal planned a one-month sample of 5–10M events. We took a contiguous 5M slice instead, which covers
about four days, so that every 10-minute window stays dense.

Data quality points that affect the results: a missing `category_code` is mapped to `unknown`, which is the
largest "category"; a few rows carry the literal text `nan` as a brand; and many purchases have no cart event
before them. The first hours of 1 October also contain a gap: there are almost no events between about 00:20 and
02:00 UTC.

## 3. System architecture

![Architecture](figures/architecture.png)

| Layer | Technology | Role |
| --- | --- | --- |
| Ingestion | Python producer, Apache Kafka 3.7 (KRaft) | Replays the CSV as JSON events |
| Processing | Spark 3.5.1 Structured Streaming, Scala 2.12 | Cleaning, windows, sketches, alerts |
| Storage | MongoDB 7, MongoDB Spark Connector 10.3 | Streaming results and cleaned events |
| Analytics | Spark SQL | Batch queries and sketch evaluation |
| Output | Streamlit, Plotly | Dashboard that reads MongoDB |

Docker Compose starts Kafka, MongoDB, the Kafka UI and the topic setup. The Spark job, the producer and the
dashboard are started from the command line.

**Producer.** It reads the CSV line by line and sends each event to `clickstream.events` (3 partitions) keyed by
`user_id`, so the events of one user keep their order. The original `event_time` is kept, and processing uses it
as event time. The replay speed is either a fixed rate or a speed-up of event time. `event_id` is a SHA-1
fingerprint of session, time, type and product. Every send is confirmed by a callback; the producer reports
delivered and failed counts and exits with an error if anything was lost.

**Idempotent storage.** Every MongoDB document has a deterministic `_id` and is written as an upsert, so writing
a batch twice does not duplicate documents. Each streaming query has its own checkpoint.

## 4. Implementation

### 4.1 Kafka setup

One Apache Kafka 3.7 broker runs in KRaft mode, without ZooKeeper. A setup container creates the topics, and
automatic topic creation is off, so a mistyped topic name fails instead of creating a new topic.

| Topic | Partitions | Key | Content |
| --- | --- | --- | --- |
| `clickstream.events` | 3 | `user_id` | One JSON message per event |
| `clickstream.alerts` | 1 | alert id | One JSON message per cart-abandonment alert |

### 4.2 Streaming jobs

One Spark application runs the streaming queries. Each has its own checkpoint, so it can resume after a failure.

**Event time and watermarks.** All windows use the time at which an event happened (`event_time`), not the time at
which it reached Spark. The results therefore do not depend on how fast the file is replayed, as long as events
arrive in roughly their original order. Events can still arrive out of order, so Spark keeps a *watermark*: the
latest event time it has seen minus 5 minutes. The watermark decides three things:

- a window is complete, and in append mode is written, only when the watermark passes its end;
- an event that arrives for an already completed window is dropped by the built-in window aggregations;
- state older than the watermark can be discarded, so memory does not grow with the length of the stream.

The price is delay: a result appears only after events at least 5 minutes newer than the window's end have been
read. When a finite file is replayed, the last windows are never written, because no later event moves the
watermark. Each micro-batch reads at most 50,000 events.

**Cleaning and de-duplication.** The JSON is parsed against a fixed schema and duplicates are removed with
`dropDuplicatesWithinWatermark("event_id")`, which keeps only recent ids in state. A repeated event is removed
when it falls within the watermark delay of the first one. The cleaned events are stored in `events_clean`.

**Category metrics.** 10-minute tumbling windows per category count views, carts and purchases, and estimate
distinct visitors with HyperLogLog. A window is written once, after the watermark passes its end.

**Top products.** The 10 most viewed products of every 10-minute window are estimated with our own Count-Min
Sketch. One sketch per open window is kept on the driver and updated by every micro-batch inside
`foreachBatch`, so the ranking is visible while the window is still open. The sketch is the only counter: no
exact per-product table is kept. A window stays open for one micro-batch after the watermark passes it, because
the Kafka partitions are read together and an event can arrive one batch later. A retried batch id is ignored.

**Cart-abandonment alerts.** Over 30-minute windows sliding every 5 minutes, a category raises an alert when it
has at least 50 carts and `1 - purchases / carts` is above 70%. Alerts go to MongoDB and to the Kafka topic
`clickstream.alerts`. De-duplication matters here: the 5M sample repeats 2,659 cart events, and counting them
would give 42 alerts instead of 22.

### 4.3 Batch jobs

The batch job registers the events as a Spark SQL view, read from `events_clean` or directly from the CSV, and runs
four queries: the funnel by category, hourly trends, the funnel by brand, and revenue by price band. The last one
is a left join between a small table of price bands and the purchase events, so an empty band still appears.
A second job evaluates the two sketches against exact results (section 5).

### 4.4 Storage design

MongoDB holds one collection per kind of result. Each document has an `_id` computed from its content, for example
window start and category, and is written as an upsert.

| Collection | One document per | Main fields |
| --- | --- | --- |
| `events_clean` | unique event | the event fields, `event_time` as a date |
| `window_metrics` | category and 10-minute window | views, carts, purchases, distinct visitors |
| `top_products` | 10-minute window | 10 products with estimated views, sketch size |
| `alerts` | category and 30-minute window | carts, purchases, abandonment rate |
| `pds_evaluation` | structure, parameter, window and key | exact and approximate value, error, memory, time |

## 5. Probabilistic data structures

### 5.1 HyperLogLog

An exact distinct count keeps every `user_id` of a window in state. HyperLogLog++ [2], used through Spark's
`approx_count_distinct`, keeps a fixed-size summary. We tested a target relative standard deviation (rsd) of
0.01, 0.02 and 0.05; the pipeline uses 0.02. It keeps the mean error near 0.15% with a 4 KB sketch, while 0.01
needs four times the memory to reach 0.05%.

### 5.2 Count-Min Sketch

A Count-Min Sketch [3] is a table of `d` rows and `w` counters. Adding an item increments one counter per row,
and the estimate is the minimum of those counters. It never under-estimates, and the over-estimate is at most
`εN` with probability `1 − δ`, where `N` is the number of items. With `w = ⌈e/ε⌉` and `d = ⌈ln(1/δ)⌉`,
ε = 0.001 and δ = 0.01 give 2,719 × 5 counters (54,380 bytes). ε = 0.001 limits the over-estimate to 0.1% of the views in a window, and δ = 0.01 makes that bound
hold with 99% probability using 5 hash functions, one per row; δ = 0.001 would need 7 rows, 40% more memory.
Our implementation keeps a set of at most 10
candidate products and replaces the smallest candidate when a new product's estimate is higher.

### 5.3 Evaluation method

Both structures are compared with exact results (`countDistinct`, `groupBy().count()`) on the same 10-minute
windows of the de-duplicated 5M sample. Times are the median of three runs after one warm-up.

### 5.4 Results: HyperLogLog (54,439 category windows)

| rsd | Mean error | Largest error | Sketch memory | Time | Exact time | Mean exact memory |
| --- | --- | --- | --- | --- | --- | --- |
| 0.01 | 0.047% | 50% | 16,384 B | 1,460 ms | 74 ms | 240 B |
| 0.02 | 0.151% | 50% | 4,096 B | 352 ms | 74 ms | 240 B |
| 0.05 | 0.825% | 50% | 512 B | 84 ms | 74 ms | 240 B |

The largest errors come from windows with very few visitors, where being off by one visitor is a large
percentage. Sketch memory is the theoretical register array (one byte per register); Spark's actual buffer for
rsd 0.02 is 3,280 bytes.

![HyperLogLog: mean error against sketch memory](figures/real_oct_5M/hll_error_vs_memory.png)

**Distinct visitors per category per hour** (11,197 category-hours):

| rsd | Mean error | Largest error | Sketch memory | Time | Exact time |
| --- | --- | --- | --- | --- | --- |
| 0.01 | 0.114% | 20% | 16,384 B | 929 ms | 25 ms |
| 0.02 | 0.357% | 25% | 4,096 B | 180 ms | 25 ms |
| 0.05 | 1.578% | 50% | 512 B | 55 ms | 25 ms |

With one-hour windows the average exact set grows to about 903 B, and the largest to 57,008 B (about 7,100
visitors). For that largest category-hour the 4 KB sketch is about 14 times smaller than the exact set, while on
the average category-hour the exact set is still smaller.

### 5.5 Results: Count-Min Sketch (586 windows)

| ε | Mean error of top-10 counts | Top-10 precision | Sketch memory | Time | Exact time | Mean exact memory |
| --- | --- | --- | --- | --- | --- | --- |
| 0.01 | 39.8% | 92.4% | 5,440 B | 3,402 ms | 1,253 ms | 57,892 B |
| 0.001 | 0.72% | 97.1% | 54,380 B | 3,342 ms | 1,253 ms | 57,892 B |
| 0.0001 | 0.00% | 97.2% | 543,660 B | 3,071 ms | 1,253 ms | 57,892 B |

Precision below 100% at zero error is consistent with ties at the tenth place, where several products have the
same count.

![Count-Min Sketch: mean error against sketch memory](figures/real_oct_5M/cms_error_vs_memory.png)

![Count-Min Sketch: top-10 precision](figures/real_oct_5M/cms_top10_precision.png)

Moving from ε = 0.01 to ε = 0.001 uses ten times the memory and removes almost all of the error. Going further to
ε = 0.0001 costs another factor of ten and adds little, which supports ε = 0.001 for the pipeline. Running times
change between runs on the same machine, so only large differences between them are meaningful.

### 5.6 What these results mean

At this data size **the sketches do not pay off in time, and mostly not in memory.** Exact computation was
faster in every setting. A typical category window has so few visitors that an exact set (about 240 B) is
smaller than any HyperLogLog tested. For top products, the chosen sketch (54 KB) uses about the same memory as
the exact table (58 KB, estimated at 16 bytes per product, without JVM overhead).

The advantage of both structures is that their size is fixed while exact state grows with the number of distinct
users and products. That would matter for longer windows or much heavier traffic. We did not measure at such a
scale, so we do not claim a saving for this workload.

The hourly results show where the break-even lies: HyperLogLog at rsd 0.02 saves memory only for
category-windows with more than about 500 distinct visitors (4,096 B at 8 B per id).

## 6. Results

### 6.1 End-to-end test on the 5M sample

The whole pipeline ran on one 8 GB MacBook, and the stored results were compared with exact values computed
independently from the CSV.

| Check | Result |
| --- | --- |
| Events delivered to Kafka | 5,000,000, none failed |
| `events_clean` | 4,997,060, equal to the number of unique events |
| `window_metrics` | views, carts and purchases correct in all 54,298 documents |
| `alerts` | the same 22 alerts as computed from the CSV |
| `top_products` (separate run, final version) | 586 windows, no estimate below the exact count, 5,804 of 5,860 listed products in the true top 10 (ties allowed) |
| Average end-to-end throughput | 3,345 events/s (4,997,060 events in 1,494 s) |

`window_metrics` lacks the last two windows of the file (141 documents), because no later event moves the
watermark past them. The throughput was measured once, on this machine, with all queries writing to MongoDB.

### 6.2 Problems found by testing

- The producer did not check delivery. Under memory pressure about 818,000 of 5,000,000 events were lost
  silently. It now confirms every send.
- The top-products query first closed windows too early, and in the full run 10 estimates were below the exact
  count. Keeping a window open one more micro-batch removed them in the repeated run. The two runs used
  different replay rates, so this is not a controlled comparison.
- MongoDB was killed for lack of memory while unrelated containers were running.

A second complete run on 14 December gave the same numbers of events, windows, top-product windows and alerts
(4,997,060, 54,298, 586 and 22), although MongoDB was killed during the run and the streaming job was resumed
from its checkpoint.

### 6.3 Batch analytics

The batch queries run with Spark SQL over `events_clean` in MongoDB; the figures below are from that run on the
4,997,060 de-duplicated events.

| Category | Views | Carts | Purchases | View to purchase |
| --- | --- | --- | --- | --- |
| unknown | 1,523,759 | 8,671 | 18,293 | 1.20% |
| electronics.smartphone | 1,308,400 | 61,958 | 40,061 | 3.06% |
| electronics.clocks | 174,319 | 2,461 | 2,253 | 1.29% |
| computers.notebook | 145,438 | 1,753 | 2,029 | 1.40% |
| electronics.audio.headphone | 125,587 | 6,246 | 3,895 | 3.10% |

| Price band | Purchases | Revenue |
| --- | --- | --- |
| 0–50 | 12,879 | 370,852 |
| 50–100 | 9,777 | 713,054 |
| 100–250 | 27,388 | 4,485,997 |
| 250–500 | 18,480 | 6,245,674 |
| 500+ | 16,793 | 15,607,919 |

For a store manager: smartphones draw most identified traffic and convert about 3% of views, and the 500+ band
brings the most revenue (about 57%) from about 20% of purchases. In several categories purchases exceed carts,
so the funnel is not a strict sequence in this data.

**By brand** (the five brands with the most views, excluding events without a brand):

| Brand | Views | Carts | Purchases | View to purchase |
| --- | --- | --- | --- | --- |
| samsung | 580,757 | 32,152 | 20,070 | 3.46% |
| apple | 493,604 | 25,465 | 17,615 | 3.57% |
| xiaomi | 339,130 | 12,387 | 6,495 | 1.92% |
| huawei | 136,114 | 4,916 | 2,983 | 2.19% |
| lucente | 67,656 | 0 | 1,297 | 1.92% |

**Hourly trend** (average per hour of day over the four full days, 1–4 October, UTC):

| Hour | Views | Carts | Purchases |
| --- | --- | --- | --- |
| 03:00 | 46,063 | 901 | 921 |
| 09:00 | 67,542 | 1,817 | 1,663 |
| 16:00 | 90,855 | 1,186 | 987 |
| 23:00 | 6,310 | 99 | 89 |

Views peak around 16:00, while carts and purchases peak in the morning, around 09:00. A store manager should
therefore not use traffic alone to choose the hour of a promotion. This is four days of one store, so it is an
observation, not a general pattern.

### 6.4 Dashboard

The Streamlit dashboard shows headline numbers, views over time, the funnel, top categories, trending products,
abandonment alerts and the error-versus-memory charts, with filters for time range and category.

![Dashboard: totals and views over time on the 5M sample](figures/dashboard.png)

![Dashboard: cart-abandonment alerts](figures/dashboard_alerts.png)

## 7. Challenges, limitations and future work

### 7.1 Challenges

The main problems were found by testing on the full sample (section 6.2): silent loss in the producer, windows
closing too early in the top-products query, and memory on an 8 GB laptop. MongoDB was killed for lack of memory
more than once, so its cache is now limited to 0.5 GB. The dashboard first fetched every evaluation document on
each refresh, which took 26 s on the 5M results; MongoDB now does the grouping.

### 7.2 Limitations

- **Abandonment is an indicator, not true abandonment.** It is a ratio of event counts in a window and does not
  match a purchase to its cart.
- **Event identity.** Two identical events of one session in the same second get the same id, and one of them is
  removed.
- **Top-products state is in memory.** After a restart, windows that were open start from empty sketches.
- **Single machine.** One Kafka broker, no replication, Spark in local mode. We did not test scaling out or
  recovery from failures.
- **Differences from the proposal.** The alert topic is `clickstream.alerts` rather than `alerts`; top-k uses a
  bounded set rather than a heap; the dashboard shows distinct visitors per 10-minute window, and the hourly counts
  are computed only in the evaluation job; Spark, the
  producer and the dashboard are not launched by Docker Compose.

### 7.3 With more time

- Match each purchase to its cart by `user_session`, to measure real abandonment.
- Store the Count-Min Sketches, so a restart does not lose the open windows.
- Run Kafka with replication and Spark on a cluster, and test recovery from failures.
- Repeat the sketch evaluation on longer windows and a full month, where fixed-size sketches should pay off.
- Start the whole pipeline, including Spark, the producer and the dashboard, from Docker Compose.

## 8. Contribution statement

| Member | Work |
| --- | --- |
| Mu'min Awwad | Architecture, Docker setup, producer, dashboard, top-products and cart-alert queries, Kafka alert output, hourly distinct-visitor evaluation, integration testing |
| Rua'a Saleh | De-duplication, MongoDB sink, category window metrics; alternative versions of the top-products and alert-output code (kept in the history, not used) |
| Najeh Hashaykeh | HyperLogLog and Count-Min Sketch, their evaluation, batch queries |

The commit history of the repository records each member's work.

## 9. Use of AI tools and sources

AI coding assistants were used in this project for writing and reviewing code and tests, debugging,
documentation, drafting and revising this report, and producing the demo video. The output was checked by running
the automated Scala and Python tests and by comparing stored results with values computed independently from the
CSV.

## References

1. M. Kechinov, *eCommerce behavior data from multi category store*, Kaggle (data from REES46 Open CDP).
   <https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store>
2. S. Heule, M. Nunkesser, A. Hall, "HyperLogLog in practice: algorithmic engineering of a state of the art
   cardinality estimation algorithm", EDBT 2013.
3. G. Cormode, S. Muthukrishnan, "An improved data stream summary: the count-min sketch and its applications",
   Journal of Algorithms 55(1), 2005.
4. Apache Spark, *Structured Streaming Programming Guide*.
   <https://spark.apache.org/docs/3.5.1/structured-streaming-programming-guide.html>
