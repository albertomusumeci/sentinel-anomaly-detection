"""Producer throughput benchmark against the local broker."""

from __future__ import annotations

import argparse
import json

from .producer import DEFAULT_BOOTSTRAP, DEFAULT_TOPIC, run_producer


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--topic", default=DEFAULT_TOPIC + ".bench")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    args = parser.parse_args()
    stats = run_producer(
        events=args.events, seed=args.seed, topic=args.topic, bootstrap=args.bootstrap
    )
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
