# Sentinel: Real Time Anomaly Detection Platform

**Industrial sensor streams in. Tagged alerts out, with every detection scored against known ground truth.**

[![Python](https://img.shields.io/badge/Python-3.12%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Streaming](https://img.shields.io/badge/Kafka%20compatible-Redpanda-232F3E?logo=apachekafka&logoColor=white)](https://redpanda.com/)
[![Docker](https://img.shields.io/badge/Docker-ready-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Tests](https://img.shields.io/badge/tests-10_passed-brightgreen)](tests/test_detector.py)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

![Sentinel live dashboard with sampled sensor values and the latest alerts](docs/images/sentinel-dashboard.png)

*Live dashboard after a consumer run: sampled sensor values per sensor plus the latest alerts, with detection quality scored separately on a labeled golden set.*

---

## Table of contents

- [The problem](#the-problem-why-this-exists)
- [What this project does](#what-this-project-does)
- [Architecture](#architecture)
- [Measured results](#measured-results)
- [Quickstart A: Docker broker and the live pipeline](#quickstart-a-docker-broker-and-the-live-pipeline)
- [Quickstart B: Local core without Docker](#quickstart-b-local-core-without-docker)
- [CLI reference](#cli-reference)
- [Configuration](#configuration)
- [Project layout](#project-layout)
- [Design decisions worth stealing](#design-decisions-worth-stealing)
- [Testing and CI](#testing-and-ci)
- [Configuration and secrets](#configuration-and-secrets)
- [Troubleshooting](#troubleshooting)
- [Honest scope and limitations](#honest-scope-and-limitations)
- [Documentation](#documentation)
- [License](#license)

---

## The problem: why this exists

Industrial plants stream thousands of sensor readings, and the costly failures are rarely loud: a temperature drifting out of band, a vibration signal freezing at one value, a pressure spike buried in noise. Threshold alarms miss the slow patterns, and raw streams without labels cannot tell you whether a detector actually works.

This project builds the honest version of that monitoring loop: a deterministic synthetic stream with **known injected anomalies**, a detector that flags point anomalies and stuck sensors live, and a golden set evaluator that scores precision and recall against ground truth instead of vibes.

## What this project does

1. **Generates** seeded sensor events for 3 plants (temperature, pressure, vibration) with labeled spike, drift and stuck anomalies at a configurable rate.
2. **Produces** batched events to a Kafka compatible broker (Redpanda) topic `sensors.raw`.
3. **Detects** anomalies in a streaming consumer: rolling z score over a sliding window with O(1) incremental statistics, plus a zero variance stuck sensor rule that alerts once per episode.
4. **Publishes** alerts to `sensors.alerts` and appends sampled events and alerts to JSONL logs.
5. **Visualizes** the live stream in a zero dependency dashboard (stdlib HTTP server plus a canvas chart polling `/data.json`).
6. **Scores** detector quality on a golden set (precision, recall, false positive rate) and tunes the threshold behind the `DETECTOR_V2` feature flag with instant rollback by configuration.

## Architecture

```mermaid
flowchart LR
    GEN["Seeded event generator<br/>spike · drift · stuck"] --> BROKER[("Redpanda<br/>sensors.raw")]
    BROKER --> CONS["Consumer + Detector<br/>rolling z score · stuck rule"]
    CONS --> ALERTS[("sensors.alerts<br/>+ JSONL logs")]
    ALERTS --> DASH["Dashboard<br/>canvas chart"]
    GEN -. labeled golden set .-> EVAL["Evaluator<br/>precision · recall · FPR"]
    CONS -. same detector .-> EVAL
```

| Component | Role | Why it is here |
|---|---|---|
| `sentinel/events.py` | Deterministic synthetic stream with labeled anomalies | Detection quality is only measurable against known ground truth. |
| `sentinel/detector.py` | Sliding window z score with incremental sum and sum of squares, plus stuck rule | O(1) update per event keeps throughput flat as the stream grows. |
| `sentinel/producer.py` / `bench.py` | Batched producer and throughput benchmark | Separates generation cost from detection cost when measuring. |
| `sentinel/consumer.py` | Streaming consumer, alert topic, JSONL logs, latency percentiles | The live path: catch up throughput and steady state latency are measured here. |
| `sentinel/evaluate.py` | Golden set scoring (TP, FP, FN, TN) | Turns detector behaviour into precision, recall and false positive rate. |
| `sentinel/dashboard.py` | Stdlib HTTP server and canvas chart over the JSONL logs | Zero frontend dependencies, runs anywhere a broker and logs exist. |

## Measured results

Measured locally (Intel i7 11800H, 8 cores, Docker Desktop, Python 3.14). Timings vary by machine; the seeded streams and counts below are reproducible.

| Metric | Measured |
|---|---|
| Producer throughput (50K events, batched) | 15,109 msg/s in 3.31 s |
| Consumer catch up throughput (50K from earliest) | 45,925 msg/s in 1.09 s, 397 alerts |
| Live pipeline latency (20K events, virgin topic) | p50 29.9 ms, p99 66.9 ms |
| Golden eval (200K events, 2% injected anomalies) | precision 99.88%, recall 39.64%, FPR 0.001% (TP 1632, FP 2, FN 2485, TN 195881) |
| Unit tests | 10 passed |
| Coverage (detector, events, evaluate) | 92.9% (detector 98%, events 100%, evaluate 73%) |

Recall is event level across spike, drift and stuck injections: spikes are detected near perfectly, while drift labels and repeated stuck readings dominate the misses by design (the rolling window adapts after a level shift, and a stuck sensor alerts once per episode). Precision and false positive rate are the operationally relevant strengths for alerting.

## Quickstart A: Docker broker and the live pipeline

**Prerequisites:** Docker Desktop running, Python 3.12 or newer, Git optional.

```powershell
# 1: Start the broker
docker compose up -d

# 2: Environment
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt

# 3: Create topics (once)
.\.venv\Scripts\python.exe -c "from kafka.admin import KafkaAdminClient, NewTopic; KafkaAdminClient(bootstrap_servers='localhost:19092').create_topics([NewTopic('sensors.raw', 3, 1), NewTopic('sensors.alerts', 1, 1)])"

# 4: Produce events
.\.venv\Scripts\python.exe -m sentinel.producer --events 50000 --seed 42

# 5: Consume and detect (fresh group to replay from the start)
.\.venv\Scripts\python.exe -m sentinel.consumer --max-messages 50000 --group-id sentinel-detector-v1

# 6: Dashboard (optional, after a consumer run wrote data/*.jsonl)
.\.venv\Scripts\python.exe -m sentinel.dashboard   # http://127.0.0.1:8501
```

<details>
<summary><b>Same commands on macOS and Linux (bash)</b></summary>

```bash
docker compose up -d
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -c "from kafka.admin import KafkaAdminClient, NewTopic; KafkaAdminClient(bootstrap_servers='localhost:19092').create_topics([NewTopic('sensors.raw', 3, 1), NewTopic('sensors.alerts', 1, 1)])"
.venv/bin/python -m sentinel.producer --events 50000 --seed 42
.venv/bin/python -m sentinel.consumer --max-messages 50000 --group-id sentinel-detector-v1
.venv/bin/python -m sentinel.dashboard   # http://127.0.0.1:8501
docker compose down   # when done
```
</details>

## Quickstart B: Local core without Docker

The evaluator and the test suite need no broker:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m sentinel.evaluate --events 200000 --seed 42
.\.venv\Scripts\python.exe -m pytest tests -q --cov=sentinel.detector --cov=sentinel.events --cov=sentinel.evaluate
```

## CLI reference

| Module | Command | Main options |
|---|---|---|
| `sentinel.producer` | `python -m sentinel.producer` | `--events` (50000), `--seed` (42), `--anomaly-rate` (0.02), `--topic`, `--bootstrap` |
| `sentinel.consumer` | `python -m sentinel.consumer` | `--max-messages`, `--timeout-sec` (30), `--topic`, `--bootstrap`, `--group-id` |
| `sentinel.evaluate` | `python -m sentinel.evaluate` | `--events` (200000), `--seed` (42), `--anomaly-rate` (0.02), `--v2` |
| `sentinel.bench` | `python -m sentinel.bench` | `--events` (50000), `--seed` (42), `--topic`, `--bootstrap` |
| `sentinel.dashboard` | `python -m sentinel.dashboard` | `PORT` env (default 8501), serves `/` and `/data.json` |

## Configuration

| Variable | Used by | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | producer, consumer, bench | Broker address (default `localhost:19092`) |
| `DETECTOR_V2` | consumer | `1`, `true` or `yes` selects the v2 z threshold (3.5 instead of 4.0) |
| `PORT` | dashboard | HTTP port (default 8501) |

See `.env.example` for the variable names; in your shell, export the ones you need before running a module (the code reads the process environment).

## Project layout

```
.
├── sentinel/
│   ├── events.py        # seeded synthetic events with labeled anomalies
│   ├── detector.py      # rolling z score plus stuck sensor rule, v2 flag
│   ├── producer.py      # batched Kafka producer
│   ├── consumer.py      # streaming consumer, alerts topic, latency percentiles
│   ├── evaluate.py      # golden set precision, recall and false positive rate
│   ├── dashboard.py     # stdlib HTTP server and canvas chart over JSONL logs
│   └── bench.py         # producer throughput benchmark
├── tests/               # events, detector and evaluator unit tests
├── docs/
│   ├── DEVELOPMENT.md   # developer guide: architecture, runbook, measured results
│   └── images/          # pipeline flow visual used in this README
├── docker-compose.yml   # single node Redpanda broker
├── requirements.txt     # kafka-python-ng only
├── requirements-dev.txt # runtime plus pytest and pytest-cov
├── .env.example         # environment variable names (copy values into your shell)
└── .github/workflows/ci.yml
```

## Design decisions worth stealing

- **Incremental statistics.** The detector keeps running sum and sum of squares per sensor, so each event costs O(1) regardless of window size, and throughput stays flat as the stream grows.
- **Alert once per stuck episode.** A frozen sensor raises one alert and stays quiet until readings move again, which keeps alert volume sane during long faults.
- **Seeded ground truth.** The generator knows exactly which events it corrupted and how, so precision and recall are measured facts. Changing the seed changes the stream, never the scoring code path.
- **Flag instead of redeploy.** The v2 threshold ships behind `DETECTOR_V2` (consumer env) and `--v2` (evaluator): rollback is setting the flag off, and CI exercises both values in a matrix.
- **JSONL as the dashboard contract.** The consumer appends sampled events and every alert to plain JSONL files, so the dashboard needs no database and no extra dependencies.

## Testing and CI

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q --cov=sentinel.detector --cov=sentinel.events --cov=sentinel.evaluate --cov-report=term-missing
```

10 tests, all running by default (none is opt-in or skipped): warmup behaviour, spike detection, stuck episodes, the v2 threshold boundary, generator determinism and anomaly rate bounds, and evaluator metric sanity. Coverage is 92.9% on the three core modules (detector 98%, events 100%, evaluate 73%; the uncovered lines are the `main()` CLI wrappers).

GitHub Actions (`.github/workflows/ci.yml`) runs the same suite on Python 3.12 with a `DETECTOR_V2` matrix (off and on) and fails under 85% coverage on the core modules.

## Configuration and secrets

This stack carries no credentials: the broker runs locally without authentication for development, and configuration comes from environment variables (see `.env.example`). Keep any personal `.env` file gitignored and never commit it, and keep the broker and dashboard bound to `localhost` unless you add real authentication and TLS.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `docker ps` cannot connect to the daemon | Docker Desktop is not running, start it, wait for the engine, retry. |
| Producer or consumer cannot reach the broker | Check `docker compose ps` (container `sentinel-redpanda` Up, port 19092 published) and `KAFKA_BOOTSTRAP`. |
| Unknown topic errors on first run | Create the topics once (Quickstart A, step 3) or let the producer auto create with defaults. |
| Dashboard shows no data | It reads `data/events.jsonl` and `data/alerts.jsonl`, run the consumer first (Quickstart A, step 5). |
| Latency looks huge on a catch up run | Backlog runs measure queue waiting time, not processing latency; use a virgin topic and fresh group for steady state latency (see the developer guide). |
| `DETECTOR_V2` seems ignored | The consumer reads it from its own process environment at startup; set it in the same shell that launches the consumer. |
| Port 19092 or 8501 already in use | Stop the conflicting service or change the host side of the port mapping. |

## Honest scope and limitations

- **Synthetic data only:** the stream is generated locally with seeded labels. It proves detection behaviour and scoring, not performance on a real plant historians.
- **Recall is the known limit:** drift events stop alerting after the rolling window adapts, and stuck sensors alert once per episode by design. Adaptive thresholds, CUSUM style change detection and episode level scoring are the natural next steps.
- **Single node broker:** Redpanda runs locally for development. The v2 flag is exercised in CI, not deployed as a cloud canary.
- **No Terraform module yet:** infrastructure as code for the local Docker setup is planned next.

## Documentation

- **[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md)**, developer guide: step by step runbook from scaffold to measurements, with verification checkpoints and honest gaps.

## License

MIT, see [LICENSE](LICENSE). Use it, learn from it, build on it.
