from sentinel.events import EventGenerator, make_sensors


def test_event_schema() -> None:
    gen = EventGenerator(seed=1)
    event, _ = gen.next_event()
    assert set(event) == {
        "event_id",
        "ts_ms",
        "seq",
        "plant_id",
        "sensor_id",
        "metric",
        "value",
    }
    assert event["metric"] in ("temperature_c", "pressure_bar", "vibration_mm_s")


def test_generator_is_deterministic_per_seed() -> None:
    first = [e for e, _ in EventGenerator(seed=7).generate(25)]
    second = [e for e, _ in EventGenerator(seed=7).generate(25)]
    assert first == second


def test_anomaly_rate_within_bounds() -> None:
    gen = EventGenerator(seed=3, anomaly_rate=0.02)
    labeled = gen.generate(10_000)
    anomalies = sum(1 for _, is_anomaly in labeled if is_anomaly)
    assert 100 <= anomalies <= 320


def test_sensors_cover_three_plants() -> None:
    sensors = make_sensors()
    assert len(sensors) == 9
    assert {s.plant_id for s in sensors} == {"plant-1", "plant-2", "plant-3"}
