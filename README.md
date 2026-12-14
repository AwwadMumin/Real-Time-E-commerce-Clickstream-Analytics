# Real-Time E-commerce Clickstream Analytics

A streaming pipeline that shows an online store, while the day is still running, **what is trending,
who is browsing, and where sales are being lost**.

Big Data Engineering (10672333) · Fall 2026 · An-Najah National University · Dr. Hamed Abdelhaq

**Deliverables:** [final report (PDF)](docs/report/report.pdf) · [demo video, under 4 minutes](docs/demo/demo-video.mp4)

## Architecture

```mermaid
flowchart TB
    CSV[(Clickstream CSV)] --> P[Producer<br/>Python]
    P --> K[[Kafka<br/>clickstream.events]]
    K --> C[Spark Streaming: parse and de-duplicate<br/>5-minute watermark]

    C --> W[Spark: category metrics<br/>10-min windows, HyperLogLog]
    C --> T[Spark: top 10 products<br/>10-min windows, Count-Min Sketch]
    C --> A[Spark: cart alerts<br/>30-min windows, every 5 min]
    C --> E[(MongoDB<br/>events_clean)]

    W --> WM[(MongoDB<br/>window_metrics)]
    T --> TP[(MongoDB<br/>top_products)]
    A --> AL[(MongoDB<br/>alerts)]
    A --> KA[[Kafka<br/>clickstream.alerts]]

    E --> B[Spark SQL<br/>batch queries]
    E --> V[Sketch evaluation<br/>against exact results]
    V --> PE[(MongoDB<br/>pds_evaluation)]

    WM --> D[Streamlit dashboard]
    TP --> D
    AL --> D
    PE --> D
```

The same diagram as an image, for the report: [architecture.png](docs/report/figures/architecture.png).
`pds_evaluation` is filled by `sbt "runMain clickstream.pds.Evaluation --write-mongo"`.

The pipeline delivers:

- **Windowed metrics:** views, carts, purchases and distinct visitors per category, in 10-minute windows.
- **Trending products:** top 10 most-viewed products per window, using our own **Count-Min Sketch**.
- **Distinct visitors:** estimated with **HyperLogLog**.
- **Alerts:** categories whose cart-abandonment rate crosses a threshold in a 30-minute sliding window.
- **Batch analytics:** conversion funnel by category and brand, hourly trends and revenue by price band.
- **Evaluation:** both probabilistic structures against exact results (error, memory, running time).

## Tech stack

| Layer | Technology |
| --- | --- |
| Ingestion | Python 3.10 / 3.11, Apache Kafka 3.7 (KRaft) |
| Processing | Scala 2.12, Apache Spark 3.5.1, sbt, JDK 17 |
| Storage | MongoDB 7.0, MongoDB Spark Connector 10.3 |
| Visualization | Streamlit, Plotly |
| Infrastructure | Docker Compose |

## Quick start

**Prerequisites:** Docker, JDK 17, [sbt](https://www.scala-sbt.org/download/), Python 3.10 or 3.11.
Windows setup and troubleshooting are in [Getting started](docs/GETTING_STARTED.md).

```bash
# 1. Configuration and Python environment
cp .env.example .env
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Services: Kafka :9092, MongoDB :27017, Kafka UI http://localhost:8080
docker compose up -d

# 3. Streaming job (the first run downloads Scala and Spark)
cd spark
sbt "runMain clickstream.streaming.StreamingJob"
```

In a second terminal, from the repository root:

```bash
source .venv/bin/activate
python -m producer.producer --file data/sample/events_sample.csv --speedup 600
```

Parsed events appear in the streaming job's console. The job writes `events_clean`, `window_metrics`, `top_products` and `alerts` to MongoDB.

### Batch queries, dashboard and tests

```bash
# from spark/
sbt "runMain clickstream.batch.BatchQueries"                  # over the events stored in MongoDB
sbt "runMain clickstream.batch.BatchQueries --csv data/sample/events_sample.csv"
sbt "runMain clickstream.pds.Evaluation --write-mongo"        # sketches against exact results
sbt test

# from the repository root
streamlit run dashboard/app.py
pytest
```

### Dashboard

```bash
streamlit run dashboard/app.py        # http://localhost:8501
```

One filter row (time range, categories, auto-refresh) scopes everything below it. The sections are:
headline numbers with the change since the previous period, views over time, the view-cart-purchase funnel,
top categories, trending products, cart-abandonment alerts, and the error-versus-memory charts for
HyperLogLog and Count-Min Sketch. Every chart has a table view. The period always ends at the newest window in the
data, because event time comes from the replayed dataset, not from the clock.

`pds_evaluation` is written by the evaluation job. While a collection is empty, its section says what is missing.
To work on the dashboard without running the pipeline, fill a development database with demo data (its name must
end in `_dev`):

```bash
python scripts/seed_dashboard_data.py                  # from the committed sample
MONGO_DB=clickstream_dev streamlit run dashboard/app.py
```

`window_metrics` in the demo database is computed from the CSV; the other three collections are made-up values,
and the dashboard says so in a banner. The dashboard is designed for Streamlit's light theme.

### Results of the full run

`data/demo/results.archive.gz` holds the results of the 5M-event run (`window_metrics`, `top_products`,
`alerts` and `pds_evaluation`; `events_clean` is too large to commit, so the dashboard reports it as empty).
To view them without running the pipeline:

```bash
docker compose up -d mongodb
docker cp data/demo/results.archive.gz mongodb:/tmp/
docker exec mongodb mongorestore --gzip --archive=/tmp/results.archive.gz --drop
MONGO_DB=clickstream_demo streamlit run dashboard/app.py
```

In PowerShell, replace the last line with `$env:MONGO_DB="clickstream_demo"; streamlit run dashboard/app.py`.
`--drop` replaces those four collections in `clickstream_demo` if they already exist.

Spark jobs use the repository root as their working directory, so paths such as `data/...` are relative
to the root even though `sbt` is started inside `spark/`.

## Data

The project uses [eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
(REES46 Open CDP): view, cart and purchase events from a large online store.

| Location | Content |
| --- | --- |
| `data/sample/` | Small **synthetic** file for development. Not used for reported results |
| `data/raw/` | Real dataset, not committed to Git |

Get `2019-Oct.csv` into `data/raw/`, either with the script or by downloading that file from the Kaggle page
(`.csv.gz` also works), then build the sample:

```bash
bash scripts/download_data.sh                 # optional; needs a Kaggle API token
python scripts/make_sample.py --rows 5000000  # first 5M rows -> data/raw/sample_5M.csv
```

### The 5M sample

A contiguous slice from the start of October 2019, so windows stay dense.

| Property | Value |
| --- | --- |
| Period | 1 October 00:00 to 5 October 01:32 (about 4 days), in time order |
| Events | 4,817,227 views, 97,452 carts, 85,321 purchases |
| Distinct | 611,800 users, 104,341 products, 123 category codes |
| Missing values | `category_code` 31.0%, `brand` 13.9% |
| Fully identical rows | 2,940 |

### Replaying it

```bash
python -m producer.producer --file data/raw/sample_5M.csv --rate 3000
```

| Mode | Meaning |
| --- | --- |
| `--rate N` | N events per second, regardless of the gaps between event times |
| `--speedup X` | Event time runs X times faster, so the rate follows traffic through the day |
| `--speedup 0` | As fast as possible |

Events keep their original `event_time` in every mode.

Measured on a MacBook (Apple silicon) with Kafka in Docker:

| Setting | Measured throughput | Full sample (estimated) |
| --- | --- | --- |
| `--rate 1000` | 1,000 events/s | 83 min |
| `--rate 3000` | 2,999 events/s | 28 min |
| `--rate 5000` | 4,998 events/s | 17 min |
| `--speedup 150`, first 60,000 events (night) | 668 events/s | — |
| `--speedup 0` | about 15,600 events/s | about 5 min |

Use `--rate` when an experiment needs a steady load.

### End-to-end result on the 5M sample

Producer, Kafka, Spark (all queries) and MongoDB on one 8 GB MacBook, compared with exact values computed from the CSV:

| Check | Result |
| --- | --- |
| `events_clean` | 4,997,060, equal to the number of unique events |
| `window_metrics` | views, carts and purchases correct in all 54,298 documents |
| `alerts` | the same 22 alerts as computed from the CSV |
| Average end-to-end throughput | 3,345 events/s (4,997,060 events in 1,494 s) |

The last two windows of the file are not written to `window_metrics`, because no later event moves the watermark
past them. The throughput belongs to that machine and run, not to Spark in general. MongoDB ran out of memory in
an earlier attempt while other containers were running, so close them before replaying the full sample.

## Repository structure

```
clickstream-analytics/
├── producer/                 # CSV → Kafka replay (Python)
├── dashboard/                # Streamlit app: app.py, data.py (queries), charts.py (Python)
├── spark/                    # sbt project (Scala)
│   ├── build.sbt
│   ├── project/
│   └── src/
│       ├── main/scala/clickstream/
│       │   ├── common/       # Config, EventSchema, SparkSessionFactory
│       │   ├── streaming/    # Structured Streaming → MongoDB
│       │   ├── pds/          # HyperLogLog, Count-Min Sketch, evaluation
│       │   └── batch/        # Spark SQL queries
│       └── test/scala/       # Scala tests
├── .streamlit/               # Dashboard theme
├── common/                   # Names shared by the Python parts
├── data/                     # Sample data (raw data is git-ignored)
├── scripts/                  # Dataset download and sampling, demo data for the dashboard
├── tests/                    # Python tests
├── docs/                     # Contracts, tasks, guides, proposal, report
└── docker-compose.yml        # Kafka, MongoDB, Kafka UI, topic setup
```

## Team

| Member | Responsibility | Main folders |
| --- | --- | --- |
| Mu'min Awwad (leader) | Architecture, infrastructure, producer, dashboard, integration | `producer/`, `dashboard/`, `scripts/` |
| Rua'a Saleh | Streaming queries, windows, watermarks, alerts, MongoDB sink | `spark/.../streaming/` |
| Najeh Hashaykeh | HyperLogLog, Count-Min Sketch, evaluation, batch queries | `spark/.../pds/`, `spark/.../batch/` |

## Documentation

| Document | Content |
| --- | --- |
| [Getting started](docs/GETTING_STARTED.md) | Setup on macOS, Linux and Windows; troubleshooting |
| [Contracts](docs/CONTRACTS.md) | Topics, event schema, MongoDB documents, open design questions |
| [Tasks](docs/TASKS.md) | Milestones, branches and deliverables |
| [Contributing](CONTRIBUTING.md) | Ownership, branches, commits, pull requests |
| [Proposal](docs/proposal.pdf) | Original project proposal |

## Acknowledgements

Dataset: REES46 Open CDP, distributed on Kaggle by Michael Kechinov.
AI assistants were used while preparing this project; their use is acknowledged in the final report,
as the course rules require.
