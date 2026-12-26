"""Checks for partition-level skew evidence."""

import pytest

from spark_history_mcp.diagnostics import SkewConfig, analyze_data_skew
from spark_history_mcp.models.mcp_types import StageTask


def sample():
    return [
        StageTask(
            partition_id=i,
            status="SUCCESS",
            executor_id=str(i % 2),
            shuffle_read_records=10,
            shuffle_read_bytes=100,
            executor_run_time=20,
            input_records=0,
            input_bytes=0,
        )
        for i in range(6)
    ]


def run(tasks):
    return analyze_data_skew(tasks, expected_partitions=6)


def test_separate_slow_and_hot():
    tasks = sample()
    tasks[0].shuffle_read_records = 30
    tasks[1].executor_run_time = 40
    result = run(tasks[::-1])
    assert result.status == "skew_detected"
    hot, slow = result.evidence
    assert (hot.partition_id, hot.hot_metrics, hot.slow) == (
        0,
        ["shuffle_read_records"],
        False,
    )
    assert (slow.partition_id, slow.hot_metrics, slow.slow) == (1, [], True)
    assert result.executor_samples == {"0": 2, "1": 3}
    assert hot.gc_fraction is None


@pytest.mark.parametrize(
    "metric", ["shuffle_read_bytes", "input_records", "input_bytes"]
)
def test_hot_metric(metric):
    tasks = sample()
    for task in tasks:
        setattr(task, metric, 100)
    setattr(tasks[0], metric, 1000)
    tasks[0].executor_run_time = 100
    tasks[0].jvm_gc_time = 15
    result = run(tasks)
    assert result.evidence[0].hot_metrics == [metric]
    assert result.evidence[0].slow
    assert result.evidence[0].gc_fraction == 0.15
    assert result.distributions[metric].peak_share == pytest.approx(2 / 3)


def test_attempts():
    tasks = sample()
    retry = tasks[0].model_copy(
        update={"status": "FAILED", "shuffle_read_records": 10000}
    )
    assert run([retry, *tasks]).status == "no_skew_detected"
    assert run([tasks[0], *tasks]).reasons == ["ambiguous_successful_attempts"]
    assert run(tasks[:-1]).status == "insufficient_data"
    tasks[0].partition_id = None
    assert run(tasks).reasons == ["invalid_partition_id"]


@pytest.mark.parametrize(
    "n,status",
    [(1, "single_partition"), (4, "insufficient_data"), (5, "no_skew_detected")],
)
def test_small(n, status):
    assert analyze_data_skew(sample()[:n], expected_partitions=n).status == status


def test_sparse_and_missing():
    tasks = sample()
    for t in tasks:
        t.shuffle_read_records = 0
        t.shuffle_read_bytes = None
    tasks[0].shuffle_read_records = 1
    result = run(tasks)
    assert result.status == "insufficient_data"
    assert "sparse:shuffle_read_records" in result.reasons
    assert result.distributions[
        "shuffle_read_records"
    ].nonzero_fraction == pytest.approx(1 / 6)
    assert result.distributions["input_records"].peak_share is None


@pytest.mark.parametrize("bad", [None, -1])
def test_missing_runtime(bad):
    tasks = sample()
    tasks[0].executor_run_time = bad
    tasks[1].shuffle_read_records = 50
    assert run(tasks).evidence[0].slow is None


def test_config():
    tasks = sample()
    tasks[0].shuffle_read_records = 30
    assert (
        analyze_data_skew(
            tasks, expected_partitions=6, config=SkewConfig(volume_threshold=4)
        ).status
        == "no_skew_detected"
    )
    with pytest.raises(ValueError):
        SkewConfig(volume_threshold=float("inf"))
    with pytest.raises(ValueError):
        analyze_data_skew([], expected_partitions=0)


@pytest.mark.parametrize(
    "ms,priority",
    [(40, "observe"), (119, "observe"), (120, "investigate"), (1020, "high")],
)
def test_priority_uses_absolute_excess(ms, priority):
    tasks = sample()
    tasks[0].shuffle_read_bytes = 1000
    tasks[0].executor_run_time = ms
    result = run(tasks)
    assert result.priority == priority
    assert result.evidence[0].excess_ms == ms - 20
    assert result.evidence[0].signals == ["shuffle_skew"]


def test_compute_clue_without_volume_skew():
    tasks = sample()
    tasks[0].executor_run_time = 200
    tasks[0].executor_cpu_time_ns = 160_000_000
    result = run(tasks)
    assert result.status == "no_skew_detected"
    assert result.priority == "investigate"
    assert result.evidence[0].signals == ["slow_without_hotspot", "cpu_busy"]
    assert result.evidence[0].cpu_fraction == 0.8
    assert not result.executor_candidates


def test_resource_signals():
    tasks = sample()
    tasks[0].input_records = 500
    tasks[0].executor_run_time = 200
    tasks[0].jvm_gc_time = 20
    tasks[0].shuffle_fetch_wait_time = 40
    tasks[0].disk_bytes_spilled = 1
    for t in tasks[1:]:
        t.input_records = 50
    result = run(tasks)
    assert set(result.recommendations) == {
        "input_skew",
        "gc_time",
        "fetch_wait",
        "spill",
    }
    assert result.evidence[0].cpu_fraction is None


def test_sparse_not_declared_balanced_using_other_metric():
    tasks = sample()
    for t in tasks[1:]:
        t.shuffle_read_records = 0
    result = run(tasks)
    assert result.status == "insufficient_data"
    assert result.priority == "observe"
    assert "sparse" in result.recommendations
    assert not result.executor_candidates


def test_executor_comparison_when_stage_median_hides_slow_group():
    tasks = sample()
    for t in tasks[::2]:
        t.executor_run_time = 150
    result = run(tasks)
    assert result.executor_candidates == ["0"]
    assert result.priority == "investigate"
    assert result.status == "no_skew_detected"
    assert not result.evidence
    tasks[0].shuffle_read_records = 25
    assert not run(tasks).executor_candidates


def test_missing_runtime_keeps_volume_signal():
    tasks = sample()
    tasks[0].shuffle_read_records = 1000
    tasks[0].executor_run_time = None
    report = run(tasks)
    assert report.priority == "observe"
    assert report.evidence[0].excess_ms is None
    assert report.evidence[0].slow is None
    assert report.evidence[0].signals == ["shuffle_skew"]


def test_custom_minimum_time():
    tasks = sample()
    tasks[0].executor_run_time = 240
    report = analyze_data_skew(
        tasks, expected_partitions=6, config=SkewConfig(min_excess_ms=300)
    )
    assert report.priority == "observe"
