"""Streaming anomaly detector: rolling z-score plus stuck-sensor rule.

The detector keeps a sliding window per sensor with O(1) incremental
sum/sum-of-squares updates, so throughput stays flat as the stream grows.
A `use_v2` feature flag lowers the z threshold; flipping it must never
require a restart in a real deployment (here it is wired from the
DETECTOR_V2 environment variable in the consumer).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Alert:
    sensor_id: str
    plant_id: str
    metric: str
    kind: str  # "point" (z-score) or "stuck" (zero variance)
    value: float
    zscore: float
    seq: int

    def to_dict(self) -> dict:
        return {
            "sensor_id": self.sensor_id,
            "plant_id": self.plant_id,
            "metric": self.metric,
            "kind": self.kind,
            "value": self.value,
            "zscore": round(self.zscore, 3),
            "seq": self.seq,
        }


class Detector:
    def __init__(
        self,
        window: int = 100,
        warmup: int = 20,
        z_threshold: float = 4.0,
        v2_z_threshold: float = 3.5,
        use_v2: bool = False,
        stuck_after: int = 20,
    ) -> None:
        self._window = window
        self._warmup = warmup
        self._z_threshold = v2_z_threshold if use_v2 else z_threshold
        self._stuck_after = stuck_after
        self._values: dict[str, deque[float]] = {}
        self._sum: dict[str, float] = {}
        self._sumsq: dict[str, float] = {}
        self._stuck_alerted: set[str] = set()

    def _window_for(self, sensor_id: str) -> deque[float]:
        dq = self._values.get(sensor_id)
        if dq is None:
            dq = deque(maxlen=self._window)
            self._values[sensor_id] = dq
            self._sum[sensor_id] = 0.0
            self._sumsq[sensor_id] = 0.0
        return dq

    def process(self, event: dict) -> Alert | None:
        sensor_id = str(event["sensor_id"])
        value = float(event["value"])
        dq = self._window_for(sensor_id)

        previous = dq[-1] if dq else None
        n = len(dq)
        zscore = 0.0
        if n >= self._warmup:
            mean = self._sum[sensor_id] / n
            var = max(self._sumsq[sensor_id] / n - mean * mean, 0.0)
            sd = var**0.5
            zscore = (value - mean) / sd if sd > 0 else 0.0

        if len(dq) == dq.maxlen and dq.maxlen:
            evicted = dq[0]
            self._sum[sensor_id] -= evicted
            self._sumsq[sensor_id] -= evicted * evicted
        dq.append(value)
        self._sum[sensor_id] += value
        self._sumsq[sensor_id] += value * value

        if previous is not None and value != previous:
            self._stuck_alerted.discard(sensor_id)

        if len(dq) >= self._stuck_after:
            tail = list(dq)[-self._stuck_after :]
            if all(v == tail[0] for v in tail) and sensor_id not in self._stuck_alerted:
                self._stuck_alerted.add(sensor_id)
                return Alert(
                    sensor_id=sensor_id,
                    plant_id=str(event.get("plant_id", "")),
                    metric=str(event.get("metric", "")),
                    kind="stuck",
                    value=value,
                    zscore=0.0,
                    seq=int(event.get("seq", 0)),
                )

        if n >= self._warmup and abs(zscore) > self._z_threshold:
            return Alert(
                sensor_id=sensor_id,
                plant_id=str(event.get("plant_id", "")),
                metric=str(event.get("metric", "")),
                kind="point",
                value=value,
                zscore=zscore,
                seq=int(event.get("seq", 0)),
            )
        return None
