"""Synthetic industrial sensor events with seeded, labeled anomalies."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass

METRICS = ("temperature_c", "pressure_bar", "vibration_mm_s")
BASELINES = {
    "temperature_c": (72.0, 2.5),
    "pressure_bar": (6.0, 0.15),
    "vibration_mm_s": (1.8, 0.25),
}
EPOCH_MS = 1_735_689_600_000  # 2025-01-01T00:00:00Z, synthetic clock base


@dataclass(frozen=True)
class SensorSpec:
    plant_id: str
    sensor_id: str
    metric: str
    phase: float


def make_sensors(n_plants: int = 3) -> list[SensorSpec]:
    """One sensor per metric per plant (9 sensors for the default 3 plants)."""
    sensors: list[SensorSpec] = []
    for plant in range(1, n_plants + 1):
        for i, metric in enumerate(METRICS):
            sensors.append(
                SensorSpec(
                    plant_id=f"plant-{plant}",
                    sensor_id=f"{metric}-{plant}",
                    metric=metric,
                    phase=plant * 1.3 + i * 0.7,
                )
            )
    return sensors


class EventGenerator:
    """Deterministic synthetic event stream with labeled injected anomalies."""

    def __init__(
        self,
        seed: int = 42,
        anomaly_rate: float = 0.02,
        sensors: list[SensorSpec] | None = None,
    ) -> None:
        self._rng = random.Random(seed)
        self._anomaly_rate = anomaly_rate
        self._sensors = sensors or make_sensors()
        self._tick = 0
        self._stuck_value: dict[str, float] = {}

    def next_event(self) -> tuple[dict, bool]:
        self._tick += 1
        spec = self._rng.choice(self._sensors)
        base, sd = BASELINES[spec.metric]
        value = base + 1.5 * sd * math.sin(self._tick / 50.0 + spec.phase) + self._rng.gauss(0, sd)

        is_anomaly = self._rng.random() < self._anomaly_rate
        if is_anomaly:
            kind = self._rng.choice(["spike", "drift", "stuck"])
            if kind == "spike":
                value = base + sd * self._rng.choice([-1, 1]) * self._rng.uniform(8, 14)
                self._stuck_value.pop(spec.sensor_id, None)
            elif kind == "drift":
                value = base + sd * 6.0
                self._stuck_value.pop(spec.sensor_id, None)
            else:
                value = self._stuck_value.setdefault(spec.sensor_id, value)
        elif spec.sensor_id in self._stuck_value and self._rng.random() < 0.2:
            # A stuck sensor eventually recovers to live readings.
            self._stuck_value.pop(spec.sensor_id, None)

        event = {
            "event_id": f"evt-{self._tick:08d}",
            "ts_ms": EPOCH_MS + self._tick * 100,
            "seq": self._tick,
            "plant_id": spec.plant_id,
            "sensor_id": spec.sensor_id,
            "metric": spec.metric,
            "value": round(value, 4),
        }
        return event, is_anomaly

    def generate(self, count: int) -> list[tuple[dict, bool]]:
        return [self.next_event() for _ in range(count)]
