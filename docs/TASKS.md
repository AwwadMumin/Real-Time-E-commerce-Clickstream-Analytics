# Task board

One line = one branch = one PR. Tick it when merged into `main`.

## Week 1 (27 Nov – 3 Dec): data flowing end to end
- [x] **All** install Java 17 + sbt; `sbt test` passes on your laptop
- [x] **Mu'min** `feature/infra-setup` — docker compose up works on all 3 laptops; topics created
- [x] **Mu'min** `feature/producer-replay` — replay real data sample into Kafka at a controlled rate
- [x] **Rua'a** `feature/streaming-clean-sink` — `DataCleaning.deduplicate` + `MongoSink` → `events_clean`
- [x] **Rua'a** `feature/streaming-category-metrics` — `WindowMetrics`: 10-min window + watermark + HLL → `window_metrics`
- [x] **Najeh** `feature/pds-cms` — `CountMinSketch` passes all of `CountMinSketchTest`
- [x] **Najeh** `feature/pds-hll` — `HyperLogLog` (needed by `WindowMetrics`)
- [x] **Najeh** `feature/batch-queries` — hourly trend, brand funnel, price bands (on the CSV first)

## Week 2 (4 – 10 Dec): progress check in week 13 = Kafka → Spark must run live
- [x] **Rua'a + Najeh** `feature/streaming-top-products` — `TopProducts`: CMS in `foreachBatch` → `top_products`
- [x] **Rua'a** `feature/streaming-alerts` — `CartAlerts`: sliding window abandonment alerts → `alerts`
- [x] **Najeh** `feature/pds-evaluation` — HLL & CMS vs exact: error, memory, time → `pds_evaluation` + plots
- [x] **Mu'min** `feature/dashboard` — metrics, top products, alerts, PDS charts

## Week 3 (11 – 14 Dec): submission (Mon 14 Dec 23:59)
- [x] **All** integration test on the real Kaggle sample; report the measured throughput
- [x] **All** final report (6–10 pages) — each writes the section for their own part, states limitations and cites data and code sources
- [x] **Mu'min** architecture diagram + README run steps verified on a clean clone
- [x] **All** demo video (≤ 5 min)
- [ ] **All** presentation slides; everyone rehearses explaining every part
