# Getting started

For team members: how to run the project on your laptop and where to begin in your own part.
All commands run from the repository root unless a step says otherwise.

## 1. Install the tools

| Tool | Notes |
| --- | --- |
| Git | |
| Docker Desktop | Must be running before any other step |
| JDK 17 | Check with `java -version`. Newer JDKs may not work with Spark 3.5 |
| sbt | macOS: `brew install sbt`. Others: <https://www.scala-sbt.org/download/> |
| Python 3.10 or 3.11 | Producer and dashboard only |

You do not need to install Scala or Spark: sbt downloads both. The first run takes several minutes.

## 2. Start the services

macOS / Linux:

```bash
cp .env.example .env
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d
```

Windows (PowerShell):

```powershell
Copy-Item .env.example .env
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
```

Open the Kafka UI at <http://localhost:8080> and check that the topics `clickstream.events` and
`clickstream.alerts` exist.

## 3. Run the pipeline

**Terminal 1 — Spark:**

```bash
cd spark
sbt "runMain clickstream.streaming.StreamingJob"
```

**Terminal 2 — producer** (with the virtual environment active):

```bash
python -m producer.producer --file data/sample/events_sample.csv --speedup 600
```

It works when parsed events appear in the Spark terminal. Stop either process with `Ctrl+C`.

## 4. Run the tests

```bash
cd spark
sbt test        # Scala
cd ..
pytest          # Python
```

Three Count-Min Sketch tests show as **canceled** until the class is written. The dimensions test passes.

## 5. Find your part

`.../` means `spark/src/main/scala/clickstream/`.

| Member | Files | Start with |
| --- | --- | --- |
| Mu'min | `docker-compose.yml`, `producer/`, `dashboard/`, `scripts/` | Get Docker running on all three laptops |
| Rua'a | `.../streaming/` | `DataCleaning.scala`, then `MongoSink.scala`, then `WindowMetrics.scala` |
| Najeh | `.../pds/`, `.../batch/` | `CountMinSketch.scala` and `HyperLogLog.scala` |

- `???` in the code means "not written yet". The comment above it describes what is needed.
- Enable your query in `StreamingJob.scala` by uncommenting its line **after** you write it.
  Otherwise the job stops with `NotImplementedError`.
- `WindowMetrics` depends on `HyperLogLog` and `TopProducts` depends on `CountMinSketch`, so coordinate early.

## 6. Before you write code

1. Read [CONTRACTS.md](CONTRACTS.md): topic names and MongoDB document shapes.
2. Read [TASKS.md](TASKS.md): your task for this week and its branch name.
3. Read [CONTRIBUTING.md](../CONTRIBUTING.md): the Git workflow. **Individual contribution is graded from the commit history.**

## Troubleshooting

| Problem | Fix |
| --- | --- |
| Java error or `IllegalAccessError` | Point `JAVA_HOME` to JDK 17 |
| `Connection refused` on port 9092 or 27017 | Run `docker compose up -d` and wait until Kafka is healthy |
| `HADOOP_HOME and hadoop.home.dir are unset` (Windows) | Put `winutils.exe` and `hadoop.dll` for Hadoop 3.3 in `%HADOOP_HOME%\bin` |
| Running from IntelliJ fails | Open `spark/` as an sbt project with JDK 17. In the run configuration, set the working directory to the repository root and copy the JVM options from `build.sbt`. Or use the `sbt` command |
| You want a streaming query to start from the beginning again | Delete its folder under `checkpoints/` (output may be written twice) |
| Window results do not appear immediately | In append mode a window is written only after it ends and the watermark passes it |
