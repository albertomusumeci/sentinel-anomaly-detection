"""Streaming consumer: runs the detector over Kafka and records latency."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer

from .detector import Detector
from .producer import DEFAULT_BOOTSTRAP, DEFAULT_TOPIC, make_producer

ALERTS_TOPIC = "sensors.alerts"
DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(len(sorted_values) * pct))
    return round(sorted_values[idx], 2)


def run_consumer(
    max_messages: int = 0,
    timeout_s: float = 30.0,
    topic: str = DEFAULT_TOPIC,
    bootstrap: str = DEFAULT_BOOTSTRAP,
    group_id: str = "sentinel-detector",
    use_v2: bool | None = None,
    data_dir: Path = DATA_DIR,
) -> dict:
    if use_v2 is None:
        use_v2 = os.environ.get("DETECTOR_V2", "").lower() in ("1", "true", "yes")
    detector = Detector(use_v2=use_v2)
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=500,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=int(timeout_s * 1000),
    )
    alert_producer: KafkaProducer | None = None
    data_dir.mkdir(parents=True, exist_ok=True)
    alerts_path = data_dir / "alerts.jsonl"
    events_path = data_dir / "events.jsonl"
    processed = 0
    alerts = 0
    latencies: list[float] = []
    started = time.perf_counter()
    try:
        alert_producer = make_producer(bootstrap)
        with alerts_path.open("a", encoding="utf-8") as alerts_fh, events_path.open(
            "a", encoding="utf-8"
        ) as events_fh:
            for msg in consumer:
                event = msg.value
                alert = detector.process(event)
                processed += 1
                produced_at = event.get("produced_at_ms")
                if isinstance(produced_at, (int, float)):
                    latencies.append(time.time() * 1000 - float(produced_at))
                if processed % 100 == 0:
                    events_fh.write(json.dumps(event) + "\n")
                if alert is not None:
                    alerts += 1
                    record = alert.to_dict()
                    alerts_fh.write(json.dumps(record) + "\n")
                    alert_producer.send(ALERTS_TOPIC, key=alert.sensor_id, value=record)
                if max_messages and processed >= max_messages:
                    break
    finally:
        consumer.close()
        if alert_producer is not None:
            alert_producer.flush()
            alert_producer.close()
    elapsed = time.perf_counter() - started
    latencies.sort()
    return {
        "processed": processed,
        "alerts": alerts,
        "elapsed_s": round(elapsed, 3),
        "msgs_per_sec": round(processed / elapsed, 1) if elapsed > 0 else 0,
        "latency_p50_ms": percentile(latencies, 0.50),
        "latency_p99_ms": percentile(latencies, 0.99),
        "detector_v2": use_v2,
        "topic": topic,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--timeout-sec", type=float, default=30.0)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--group-id", default="sentinel-detector")
    args = parser.parse_args()
    stats = run_consumer(
        max_messages=args.max_messages,
        timeout_s=args.timeout_sec,
        topic=args.topic,
        bootstrap=args.bootstrap,
        group_id=args.group_id,
    )
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
