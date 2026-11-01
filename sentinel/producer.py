"""Batched Kafka producer for synthetic sensor events."""

from __future__ import annotations

import argparse
import json
import os
import time

from kafka import KafkaProducer

from .events import EventGenerator

DEFAULT_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
DEFAULT_TOPIC = "sensors.raw"


def make_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v, sort_keys=True).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=10,
        batch_size=65536,
        acks=1,
    )


def run_producer(
    events: int,
    seed: int = 42,
    anomaly_rate: float = 0.02,
    topic: str = DEFAULT_TOPIC,
    bootstrap: str = DEFAULT_BOOTSTRAP,
) -> dict:
    generator = EventGenerator(seed=seed, anomaly_rate=anomaly_rate)
    producer = make_producer(bootstrap)
    started = time.perf_counter()
    anomalies = 0
    try:
        for _ in range(events):
            event, is_anomaly = generator.next_event()
            anomalies += int(is_anomaly)
            payload = dict(event)
            payload["produced_at_ms"] = int(time.time() * 1000)
            producer.send(topic, key=event["sensor_id"], value=payload)
        producer.flush()
    finally:
        producer.close()
    elapsed = time.perf_counter() - started
    return {
        "produced": events,
        "anomalies_injected": anomalies,
        "elapsed_s": round(elapsed, 3),
        "msgs_per_sec": round(events / elapsed, 1) if elapsed > 0 else 0,
        "topic": topic,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    args = parser.parse_args()
    stats = run_producer(args.events, args.seed, args.anomaly_rate, args.topic, args.bootstrap)
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
