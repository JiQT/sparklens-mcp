"""Partition-level diagnostics independent of MCP and transport."""

from collections import defaultdict
from collections.abc import Sequence
from statistics import median

from spark_history_mcp.models.mcp_types import StageTask

from .interpret import interpret
from .models import PartitionEvidence, SkewConfig, SkewReport
from .statistics import summarize

VOLUME = ("shuffle_read_records", "shuffle_read_bytes", "input_records", "input_bytes")
RUNTIME = "executor_run_time"


def _nonnegative(value: int | None) -> int | None:
    return value if value is not None and value >= 0 else None


def analyze_data_skew(
    tasks: Sequence[StageTask],
    *,
    expected_partitions: int,
    config: SkewConfig | None = None,
) -> SkewReport:
    """Analyze all task attempts from exactly one stage attempt, supplied by the caller."""
    if expected_partitions < 1:
        raise ValueError("expected_partitions must be positive")
    cfg = config or SkewConfig()
    successful = [t for t in tasks if t.status == "SUCCESS"]
    ids = {t.partition_id for t in successful}
    report = SkewReport(
        status="insufficient_data", partitions=len(ids - {None}), config=cfg
    )
    if any(i is None or i < 0 for i in ids):
        report.reasons.append("invalid_partition_id")
        return report
    if len(ids) != len(successful):
        report.reasons.append("ambiguous_successful_attempts")
        return report
    if len(ids) != expected_partitions:
        report.reasons.append("incomplete_or_inconsistent_partition_count")
        return report
    if len(ids) == 1:
        report.status = "single_partition"
        return report
    for field in (*VOLUME, RUNTIME):
        dist = summarize([getattr(t, field) for t in successful])
        if dist is None:
            report.reasons.append(f"missing_or_invalid:{field}")
        else:
            report.distributions[field] = dist
            if dist.median == 0 and dist.maximum:
                report.reasons.append(f"sparse:{field}")
    if len(ids) < cfg.min_tasks:
        report.reasons.append("small_sample")
        return interpret(report)
    centers = {k: v.median for k, v in report.distributions.items() if v.median > 0}
    if not any(k in centers for k in VOLUME):
        report.reasons.append("no_volume_reference")
        return interpret(report)

    peers = defaultdict(list)
    sparse = {k for k in VOLUME if f"sparse:{k}" in report.reasons}
    if not sparse:
        report.status = "no_skew_detected"
    for task in sorted(successful, key=lambda t: t.partition_id):
        ratios = {k: getattr(task, k) / center for k, center in centers.items()}
        hot = [k for k in VOLUME if ratios.get(k, 0) >= cfg.volume_threshold]
        slow = ratios[RUNTIME] >= cfg.slow_threshold if RUNTIME in ratios else None
        runtime = _nonnegative(task.executor_run_time)
        if hot:
            report.status = "skew_detected"
        elif (
            task.executor_id
            and not sparse
            and runtime is not None
            and all(0.8 <= ratios[k] <= 1.25 for k in VOLUME if k in ratios)
        ):
            peers[task.executor_id].append(runtime)
        if not hot and not slow:
            continue
        gc = _nonnegative(task.jvm_gc_time)
        cpu = _nonnegative(task.executor_cpu_time_ns)
        report.evidence.append(
            PartitionEvidence(
                partition_id=task.partition_id,
                executor_id=task.executor_id,
                ratios=ratios,
                hot_metrics=hot,
                slow=slow,
                runtime_ms=runtime,
                excess_ms=max(0, runtime - centers[RUNTIME])
                if RUNTIME in centers
                else None,
                cpu_fraction=cpu / (runtime * 1_000_000)
                if runtime and cpu is not None
                else None,
                gc_fraction=gc / runtime if runtime and gc is not None else None,
                memory_spill_bytes=_nonnegative(task.memory_bytes_spilled),
                disk_spill_bytes=_nonnegative(task.disk_bytes_spilled),
                fetch_wait_ms=_nonnegative(task.shuffle_fetch_wait_time),
            )
        )
    report.executor_medians_ms = {k: median(v) for k, v in peers.items()}
    report.executor_samples = {k: len(v) for k, v in peers.items()}
    return interpret(report)
