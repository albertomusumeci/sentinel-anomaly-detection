"""Golden-set evaluation: feed labeled synthetic events to the detector."""

from __future__ import annotations

import argparse
import json

from .detector import Detector
from .events import EventGenerator


def run_evaluation(
    events: int = 200_000,
    seed: int = 42,
    anomaly_rate: float = 0.02,
    use_v2: bool = False,
) -> dict:
    generator = EventGenerator(seed=seed, anomaly_rate=anomaly_rate)
    detector = Detector(use_v2=use_v2)
    tp = fp = fn = tn = 0
    for _ in range(events):
        event, is_anomaly = generator.next_event()
        alert = detector.process(event)
        if alert is not None and is_anomaly:
            tp += 1
        elif alert is not None:
            fp += 1
        elif is_anomaly:
            fn += 1
        else:
            tn += 1
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    fpr = fp / (fp + tn) if (fp + tn) else 0.0
    return {
        "events": events,
        "seed": seed,
        "anomaly_rate": anomaly_rate,
        "detector_v2": use_v2,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "false_positive_rate": round(fpr, 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=200_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--v2", action="store_true", help="Use the DETECTOR_V2 threshold")
    args = parser.parse_args()
    print(json.dumps(run_evaluation(args.events, args.seed, args.anomaly_rate, args.v2), indent=2))


if __name__ == "__main__":
    main()
