# RNMP Homework 1: Stream processing with Apache Flink

Air-quality stream processing on the **Sensor.Community PMS5003** dataset (September 2026).
A Python producer replays the CSV into Kafka in (simulated) real time, and a Flink 2.3 job runs two modules:

* **Analytics:** 10-minute event-time tumbling windows per sensor (count, avg/min/max PM2.5, avg PM10, AQI category) → topic `sensor-analytics`
* **Event-driven:** per-sensor state and event-time timers that raise `HIGH_POLLUTION_SUSTAINED`, `SENSOR_OFFLINE` and `RECOVERED` alerts → topic `sensor-alerts`

All outputs are JSON. A Streamlit dashboard (bonus) shows both topics live.
The full write-up (in Macedonian) is in [`docs/RNMP_DZ1_Martin_Mitevski.pdf`](docs/RNMP_DZ1_Martin_Mitevski.pdf).

```
CSV ──► producer.py ──► Kafka: sensor-raw (4 partitions, key = sensor_id)
                                  │
                                  ▼
                 Flink job (KafkaSource, earliest | latest)
                 event time + bounded-out-of-orderness watermarks
                     ├─► analytics: keyBy → 10-min tumbling windows ──► sensor-analytics
                     │      └─ late records → side output → log
                     └─► alerts: keyBy → KeyedProcessFunction (state + timers) ──► sensor-alerts
                                  │
                                  ▼
                       Streamlit dashboard (bonus)
```

## Dataset and key

| | |
|---|---|
| Source | Sensor.Community archive, https://archive.sensor.community/csv_per_month/2026-09/2026-09_pms5003.zip |
| Format | CSV, `;` separated: `sensor_id;sensor_type;location;lat;lon;timestamp;P1;P2;P0` |
| Size | 3,818,664 readings from 212 sensors, 2026-09-01 to 2026-09-30, about 88 readings/min |
| Event time | `timestamp` (UTC, second precision) |
| Key | `sensor_id` (Kafka key and Flink `keyBy`) |
| Values | `P1` = PM10, `P2` = PM2.5, `P0` = PM1 (µg/m³) |

## Repository layout

| Path | What it is |
|---|---|
| `producer/producer.py` | Kafka producer: sorting, pacing, out-of-order records, flush marker |
| `flink-job/` | Maven project (Flink 2.3.0, `flink-connector-kafka` 5.1.0-2.3, Java 17) |
| `flink-job/src/main/java/mk/finki/rnmp/SensorStreamJob.java` | Job entry point: source, watermarks, both modules, sinks |
| `flink-job/.../functions/PmAggregate.java`, `WindowResultFunction.java` | Analytics module (AggregateFunction + ProcessWindowFunction) |
| `flink-job/.../functions/AlertFunction.java` | Event-driven module (KeyedProcessFunction, ValueState, MapState, timers) |
| `flink-job/.../functions/LateRecordLogger.java` | Logs records from the late side output |
| `flink-cluster/docker-compose.yml` | Flink 2.3 cluster (`flink:2.3.0-java17`) on the Kafka Docker network |
| `scripts/` | Download, topics, run, experiment and comparison scripts (PowerShell, some also `.sh`) |
| `scripts/compare_runs.py` | Reads both output topics, saves each run to files and diffs earliest vs latest |
| `dashboard/app.py` | Streamlit dashboard |
| `docs/` | Documentation (PDF and its HTML source) |

## Prerequisites

* Docker Desktop (running)
* Java 17 (JDK). JDK 21 also works; the build targets Java 17 (`maven.compiler.release=17`)
* Python 3.10+
* Git
* Maven is **not** needed: the project includes the Maven Wrapper (`mvnw` / `mvnw.cmd`)

All commands below are for **PowerShell on Windows**, run from the repository root.
If PowerShell refuses to run scripts, run this once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`, or run each script as `powershell -ExecutionPolicy Bypass -File <script>`.
The scripts find a JDK 17+ automatically (from `JAVA_HOME`, `~\.jdks`, `C:\Program Files\Java`, Adoptium and Microsoft locations).

## 1. One-time setup

```powershell
git clone https://github.com/stefanandonov/RNMP_homework1.git
.\scripts\setup_python.ps1
.\scripts\download_data.ps1
```

* `setup_python.ps1` creates `.venv` and installs `requirements.txt` (kafka-python, pandas, streamlit, plotly).
* `download_data.ps1` downloads the zip (about 30 MB; the server can be slow) and extracts it to `data/2026-09_pms5003.csv`.
  Other months or sensor types: `.\scripts\download_data.ps1 -Month 2026-08 -Sensor pms5003`.
* The course Kafka repo must stay in a folder named `RNMP_homework1` in the repository root.
  The Flink cluster joins its Docker network, `rnmp_homework1_default`, which is named after that folder.

## 2. Start Kafka and create the topics

```powershell
cd RNMP_homework1; docker compose up -d --wait; cd ..
.\scripts\create_topics.ps1
```

This creates `sensor-raw` (4 partitions), `sensor-analytics` and `sensor-alerts`, all with `retention.ms=-1`.
The data's event times are older than Kafka's default 7-day retention, so retention is disabled.
`.\scripts\create_topics.ps1 -Reset` deletes and recreates them.

## 3. Run everything in one command (recommended)

```powershell
.\scripts\experiment.ps1
```

The script:

1. cancels running jobs and recreates the topics
2. builds the job and starts the Flink cluster (UI: http://localhost:8081)
3. submits the job with `--offset latest`, waits until it is RUNNING, then starts the producer (live run)
4. submits the job with `--offset earliest` on the same, now complete, topic (replay run)
5. prints the logged late records and runs `compare_runs.py` (results in `runs/`)

Options: `-Start`, `-End` (data range, default 2026-09-01 00:00 to 06:00), `-Speedup` (default 720), `-LateProb` (0.05),
`-MaxDelaySec` (120), `-WatermarkSec` (60), `-NoFlush` (no end-of-data marker; results go to `runs/noflush/`).

Example, a full day at 1440x: `.\scripts\experiment.ps1 -End 2026-09-02T00:00:00 -Speedup 1440`

## 4. Run step by step

### Flink job

On the Docker Flink cluster (Java 17):

```powershell
.\scripts\run_flink_docker.ps1 -Offset latest
.\scripts\run_flink_docker.ps1 -Offset earliest -NoBuild
```

The script builds the jar (`flink-job\mvnw.cmd package`), starts `flink-cluster/docker-compose.yml` and runs
`flink run -d /opt/jobs/sensor-stream-job-1.0.0.jar --bootstrap kafka:9093 ...` inside the JobManager.
Inside Docker, Kafka is reached at `kafka:9093`.
Anything after the named parameters is passed to the job, for example `.\scripts\run_flink_docker.ps1 -Offset latest --watermark-sec 120`.

Or locally, as a MiniCluster without the Docker Flink cluster (Kafka still has to run):

```powershell
.\scripts\run_flink_local.ps1 -Offset earliest
```

Build only: `cd flink-job; .\mvnw.cmd package` produces `flink-job/target/sensor-stream-job-1.0.0.jar`.

Job arguments:

| Argument | Default | Meaning |
|---|---|---|
| `--offset` | `earliest` | `earliest` or `latest`: where the Kafka source starts |
| `--bootstrap` | `localhost:9092` | Kafka bootstrap servers (`kafka:9093` inside Docker) |
| `--watermark-sec` | `60` | bound for `forBoundedOutOfOrderness` |
| `--idle-sec` | `30` | `withIdleness` timeout for idle partitions |
| `--window-min` | `10` | tumbling window size |
| `--pm25-threshold` | `35` | PM2.5 alert threshold (µg/m³) |
| `--high-min` | `15` | how long PM2.5 must stay above the threshold |
| `--offline-min` | `30` | minutes without a reading before `SENSOR_OFFLINE` |
| `--parallelism` | `4` | job parallelism (matches the 4 partitions) |
| `--run-id` | value of `--offset` | label written into every output record |
| `--input-topic`, `--analytics-topic`, `--alerts-topic` | `sensor-raw`, `sensor-analytics`, `sensor-alerts` | topic names |
| `--checkpoint-ms` | `0` (off) | enables checkpointing when > 0 |
| `--web-ui`, `--web-ui-port` | off, `8081` | local MiniCluster with web UI (used by `run_flink_local.ps1`) |

### Producer

```powershell
.\.venv\Scripts\python producer\producer.py --speedup 720 --start 2026-09-01T00:00:00 --end 2026-09-01T06:00:00 --late-prob 0.05 --max-delay-sec 120 --flush
```

| Argument | Default | Meaning |
|---|---|---|
| `--speedup` | `60` | event-time seconds per wall-clock second (60 = 1 hour of data per minute); `0` = as fast as possible |
| `--late-prob` | `0` | probability that a record is held back and sent out of order |
| `--max-delay-sec` | `120` | a held-back record is delayed by 1 to N seconds of **event time** |
| `--start`, `--end` | whole file | UTC range, `--end` is exclusive |
| `--limit` | `0` (all) | maximum number of records |
| `--sensors` | all | comma-separated `sensor_id` filter |
| `--flush` | off | at the end, send a far-future marker (`ts` = 2100-01-01) to every partition |
| `--csv`, `--bootstrap`, `--topic`, `--seed` | `data/2026-09_pms5003.csv`, `localhost:9092`, `sensor-raw`, `42` | |

For the `latest` run, start the producer only after the job is RUNNING (Flink UI); otherwise the job misses the first records.

### Compare runs

```powershell
.\.venv\Scripts\python scripts\compare_runs.py
.\.venv\Scripts\python scripts\compare_runs.py --a earliest --b latest --out runs
```

Reads both output topics from the beginning, groups records by `run_id` and writes
`runs/<run_id>_analytics.jsonl`, `runs/<run_id>_alerts.jsonl` and `runs/summary.json`.
It prints record counts, alert types, keys found in only one run, changed values, and the runtime
(the span of `processed_at` timestamps).

### Dashboard (bonus)

```powershell
.\scripts\run_dashboard.ps1
```

Open http://localhost:8501. It reads both output topics live and refreshes every few seconds:
a map of the latest PM2.5 per sensor, windows per hour by AQI category, a per-sensor PM2.5 chart with alert markers,
an alert table, and a table view of all windows. The "Run" selector switches between `earliest`, `latest` and `all`.

## Output formats

`sensor-analytics` (key = `sensor_id`):

```json
{"sensor_id": "49199", "window_start": 1788220800000, "window_end": 1788221400000, "count": 4,
 "avg_pm25": 1.75, "min_pm25": 1.0, "max_pm25": 3.0, "avg_pm10": 2.0, "aqi_category": "GOOD",
 "lat": 51.61233389, "lon": -1.26900405, "processed_at": 1796475085656, "run_id": "earliest"}
```

`sensor-alerts` (key = `sensor_id`):

```json
{"sensor_id": "93599", "alert_type": "HIGH_POLLUTION_SUSTAINED", "ts": 1788235697000, "since": 1788234797000,
 "last_seen": 1788235697000, "duration_min": 15.0, "pm25": 54.5, "max_pm25": 65.33, "threshold": 35.0,
 "message": "PM2.5 above 35.0 ug/m3 for 15.0 min", "processed_at": 1796475086010, "run_id": "earliest"}
```

`ts`, `window_start` and `window_end` are event time (ms, UTC). `processed_at` is wall-clock time and is ignored when diffing runs.
The AQI category uses the US EPA 2024 PM2.5 breakpoints (9.0 / 35.4 / 55.4 / 125.4 / 225.4).

## Useful commands

```powershell
docker logs -f flink-taskmanager | Select-String "LATE record"
cd RNMP_homework1; .\run.sh consume_messages.py sensor-alerts
.\scripts\stop_flink_jobs.ps1
.\scripts\reset_all.ps1
```

* The first follows late records logged by the job.
* `run.sh` is the course's consumer; it needs Git Bash.
* `stop_flink_jobs.ps1` cancels running jobs; add `-Down` to also stop the Flink cluster.
* `reset_all.ps1` cancels jobs, recreates the topics and clears `runs/`.

## Shut down

```powershell
.\scripts\stop_flink_jobs.ps1 -Down
cd RNMP_homework1; docker compose down
```

## Git Bash / Linux / macOS

`scripts/download_data.sh`, `scripts/create_topics.sh [--reset]` and `scripts/run_flink_docker.sh <earliest|latest> [watermark-sec]`
do the same as their PowerShell versions. The producer and `compare_runs.py` are plain Python
(`.venv/bin/python` on Linux/macOS).
