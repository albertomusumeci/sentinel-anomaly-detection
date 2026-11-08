from sentinel.detector import Detector


def ev(sensor: str, value: float, seq: int, metric: str = "temperature_c") -> dict:
    return {
        "event_id": f"evt-{seq:08d}",
        "ts_ms": 1_735_689_600_000 + seq * 100,
        "seq": seq,
        "plant_id": "plant-1",
        "sensor_id": sensor,
        "metric": metric,
        "value": value,
    }


def feed(detector: Detector, sensor: str, values: list[float], start_seq: int = 1) -> list:
    alerts = []
    for i, v in enumerate(values):
        alert = detector.process(ev(sensor, v, start_seq + i))
        if alert is not None:
            alerts.append(alert)
    return alerts


def test_no_alert_during_warmup() -> None:
    detector = Detector(warmup=20)
    alerts = feed(detector, "temperature_c-1", [72.0] * 10 + [120.0])
    assert alerts == []


def test_spike_after_warmup_alerts() -> None:
    detector = Detector(warmup=20)
    feed(detector, "temperature_c-1", [72.0, 73.0, 71.0, 72.5, 71.5] * 6)  # 30 normal events
    alert = detector.process(ev("temperature_c-1", 110.0, 31))
    assert alert is not None
    assert alert.kind == "point"
    assert abs(alert.zscore) > 4.0


def test_stuck_sensor_alerts_once_per_episode() -> None:
    detector = Detector(warmup=5)
    alerts = feed(detector, "pressure_bar-1", [6.0] * 30)
    assert len(alerts) == 1
    assert alerts[0].kind == "stuck"


def test_normal_stream_stays_quiet() -> None:
    detector = Detector(warmup=20)
    values = [72.0 + (0.5 if i % 2 else -0.5) for i in range(120)]
    assert feed(detector, "temperature_c-9", values) == []


def test_v2_flag_lowers_threshold() -> None:
    values = [72.0, 73.0, 71.0, 72.5, 71.5] * 6
    standard = Detector(warmup=20, use_v2=False)
    feed(standard, "temperature_c-1", values)
    # z ≈ 3.5 for this value: below the standard 4.0 threshold, above v2's 3.5.
    assert standard.process(ev("temperature_c-1", 74.8, 31)) is None

    v2 = Detector(warmup=20, use_v2=True)
    feed(v2, "temperature_c-1", values)
    assert v2.process(ev("temperature_c-1", 74.8, 31)) is not None
