"""Synthetic industrial sensor events with seeded, labeled anomalies."""

from __future__ import annotations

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


