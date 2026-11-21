# Sentinel: Real Time Anomaly Detection Platform

## Goal

Build a small, honest streaming pipeline: synthetic industrial sensor events flow through a
Kafka-compatible broker (Redpanda), a Python detector flags point anomalies (rolling z-score)
and stuck sensors (zero variance), alerts are published back to Kafka and logged, an evaluator
scores the detector on a golden set with known injected anomalies, and a zero-dependency
dashboard shows the live stream. Every number in this guide was measured locally (Intel i7-11800H, 8 cores, 32 GB RAM, Docker Desktop on Windows, Python 3.14).

## Prerequisites

- Docker Desktop running (`docker ps` must succeed)
- Python 3.12 or newer
- Git

## Step 1: Scaffold

Create the folder `gap-real-time-anomaly-detection-platform-kafka-python-dashboard` with:

- `docker-compose.yml`: single-node Redpanda, advertised externally at `localhost:19092`
  (host port 19092 avoids clashes with a native Kafka on 9092)
- `sentinel/events.py`: deterministic synthetic generator (3 plants × temperature, pressure,
  vibration) with seeded spike, drift, and stuck anomalies at a configurable rate
- `sentinel/detector.py`: sliding-window detector with O(1) incremental sum/sum-of-squares,
  warmup period, stuck-sensor episode rule, and a `use_v2` threshold feature flag
- `sentinel/producer.py`, `sentinel/consumer.py`, `sentinel/bench.py`: batched Kafka I/O
- `sentinel/evaluate.py`: golden-set precision/recall/false-positive scoring
- `sentinel/dashboard.py`: stdlib HTTP server + canvas chart over the JSONL logs

## Step 2: Start the broker and create topics

```powershell
docker compose up -d
.\.venv\Scripts\python.exe -c "from kafka.admin import KafkaAdminClient, NewTopic; KafkaAdminClient(bootstrap_servers='localhost:19092').create_topics([NewTopic('sensors.raw', 3, 1), NewTopic('sensors.alerts', 1, 1), NewTopic('sensors.raw.bench', 3, 1)])"
```

Verify with `docker compose ps` (container `sentinel-redpanda` Up, port 19092 published).

## Step 3: Environment

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Dependencies: `kafka-python-ng` (pure-Python Kafka client), `pytest`, `pytest-cov`.
The detector, evaluator, and dashboard need only the standard library beyond that.

## Step 4: Unit tests and coverage

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q --cov=sentinel.detector --cov=sentinel.events --cov=sentinel.evaluate --cov-report=term-missing
```

Result locally: **10 passed**, coverage **92.9%** on the three core modules
(detector 98%, events 100%, evaluate 73%; the uncovered lines are the `main()` CLI wrappers).
Tests cover warmup behaviour, spike detection, stuck episodes (alert once per episode), the
v2 threshold flag boundary, generator determinism and anomaly-rate bounds, and evaluator
metric sanity.

## Step 5: Throughput benchmark (producer)

```powershell
.\.venv\Scripts\python.exe -m sentinel.bench --events 50000
```

Measured: 50,000 events in 3.31 s, **15,109 msg/s** (batched, linger 10 ms, acks=1), with
996 injected anomalies at the default 2% rate.

## Step 6: End to End Consume Run

```powershell
.\.venv\Scripts\python.exe -m sentinel.producer --events 50000 --seed 42
.\.venv\Scripts\python.exe -m sentinel.consumer --max-messages 50000 --group-id sentinel-detector-v1
```

Measured catch-up from the earliest offset: 50,000 processed in 1.09 s (**45,925 msg/s**),
397 alerts published to `sensors.alerts` and appended to `data/alerts.jsonl`. The p50/p99
latencies printed in this mode (2.9 s / 4.3 s) measure queue waiting time for the backlog,
not processing latency; use Step 7 for steady-state latency.

## Step 7: Steady state latency (virgin topic)

Start the consumer with a fresh group on a new topic, then produce:

```powershell
.\.venv\Scripts\python.exe -m sentinel.consumer --topic sensors.raw.live --group-id sentinel-live-v2 --max-messages 20000
.\.venv\Scripts\python.exe -m sentinel.producer --topic sensors.raw.live --events 20000 --seed 44
```

Measured: 20,000 processed live, pipeline latency **p50 29.9 ms, p99 66.9 ms** (consumer wall
time 6.46 s includes waiting for the producer). Producer rate in the same run: 14,596 msg/s.

## Step 8: Golden set evaluation

```powershell
.\.venv\Scripts\python.exe -m sentinel.evaluate --events 200000 --seed 42
```

Measured (2% injected anomalies): TP 1632, FP 2, FN 2485, TN 195881.
**Precision 99.88%, recall 39.64%, false positive rate 0.001%.**

Reading the result honestly: spikes (8-14 sigma) are detected near perfectly; recall is
event-level across spike, drift, and stuck labels, after a drift shift the rolling window
adapts and later drift events stop alerting, and a stuck sensor alerts once per episode by
design. Precision and false positive rate are the operationally relevant strengths for
alerting; recall is the known improvement area (adaptive thresholds, episode-level scoring).

## Step 9: Dashboard

```powershell
.\.venv\Scripts\python.exe -m sentinel.dashboard
```

Open `http://127.0.0.1:8501`: canvas chart of sampled sensor values per sensor plus the latest
alerts, polling `/data.json` every 2 seconds. Smoke-verified locally: 120 sampled events,
702 logged alerts after the benchmark runs.

## Step 10: Feature flag and CI

`DETECTOR_V2` (consumer env) or `--v2` (evaluator) switches the z threshold from 4.0 to 3.5;
rollback is setting the flag off, no redeploy. `.github/workflows/ci.yml` runs the suite on
Python 3.12 in a matrix over the flag, with an 85% coverage gate on the core modules.

## Measured results summary

| Metric | Measured |
|---|---|
| Producer throughput | 15,109 msg/s (50K bench) |
| Consumer catch-up throughput | 45,925 msg/s (50K from earliest) |
| Live pipeline latency | p50 29.9 ms, p99 66.9 ms (20K events) |
| Golden eval (200K, 2% anomalies) | precision 99.88%, recall 39.64%, FPR 0.001% |
| Tests | 10 passed |
| Coverage (core modules) | 92.9% |

## Next steps and honest gaps

- Terraform module for the local Docker infrastructure (validate/plan locally, no cloud spend).
- Improve drift recall with adaptive thresholds or CUSUM-style change detection; score stuck
  episodes at episode level in the evaluator.
- Real canary deployment behind the existing flag once a cloud target exists.
