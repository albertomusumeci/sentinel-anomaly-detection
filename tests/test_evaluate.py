from sentinel.evaluate import run_evaluation


def test_evaluation_shape_and_quality() -> None:
    result = run_evaluation(events=20_000, seed=11, anomaly_rate=0.02)
    assert result["events"] == 20_000
    assert result["tp"] + result["fp"] + result["fn"] + result["tn"] == 20_000
    # Spikes are detectable by z-score; drift/stuck partially. Loose bounds:
    # the point is a working, honest evaluator, not tuned thresholds.
    assert result["precision"] > 0.5
    assert 0.15 < result["recall"] < 0.95
    assert result["false_positive_rate"] < 0.02
