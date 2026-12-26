"""Explain observations without inferring an application-level slowdown."""

from statistics import median_low

from .models import PartitionEvidence, SkewReport

ADVICE = {
    "shuffle_skew": "Inspect the exchange and key frequencies before changing partitioning.",
    "input_skew": "Compare input split sizes and file layout.",
    "slow_without_hotspot": "Compare tasks with similar reads and check executor timing.",
    "cpu_busy": "Inspect CPU-heavy expressions, UDFs and per-row work.",
    "gc_time": "Check executor GC logs for pauses overlapping these tasks.",
    "spill": "Inspect sort or aggregation memory and spill volume.",
    "fetch_wait": "Check shuffle block fetches and remote executor availability.",
    "sparse": "Check empty partitions and the nonzero fraction before interpreting ratios.",
    "executor_gap": "Compare host load and GC across repeated stages for the listed executors.",
}


def _signals(item: PartitionEvidence) -> list[str]:
    signals = []
    for source in ("shuffle", "input"):
        if any(k.startswith(source + "_") for k in item.hot_metrics):
            signals.append(source + "_skew")
    if item.slow and not item.hot_metrics:
        signals.append("slow_without_hotspot")
        if item.cpu_fraction is not None and item.cpu_fraction >= 0.8:
            signals.append("cpu_busy")
    if item.gc_fraction is not None and item.gc_fraction >= 0.10:
        signals.append("gc_time")
    if item.memory_spill_bytes or item.disk_spill_bytes:
        signals.append("spill")
    if item.runtime_ms and (item.fetch_wait_ms or 0) >= 0.2 * item.runtime_ms:
        signals.append("fetch_wait")
    return signals


def interpret(report: SkewReport) -> SkewReport:
    """Rank investigation priority by absolute excess executor time, not ratio alone."""
    cfg = report.config
    if any(r.startswith("sparse:") for r in report.reasons):
        report.recommendations["sparse"] = ADVICE["sparse"]
    eligible = {
        k: v
        for k, v in report.executor_medians_ms.items()
        if report.executor_samples[k] >= cfg.min_executor_samples and v > 0
    }
    if len(eligible) >= 2:
        reference = median_low(eligible.values())
        report.executor_candidates = sorted(
            k
            for k, v in eligible.items()
            if v >= cfg.slow_threshold * reference
            and v - reference >= cfg.min_excess_ms
        )
    if report.executor_candidates:
        report.recommendations["executor_gap"] = ADVICE["executor_gap"]
    peak = 0.0
    for item in report.evidence:
        item.signals = _signals(item)
        for signal in item.signals:
            report.recommendations[signal] = ADVICE[signal]
        if item.slow:
            peak = max(peak, item.excess_ms or 0)
    if peak >= 10 * cfg.min_excess_ms:
        report.priority = "high"
    elif peak >= cfg.min_excess_ms or report.executor_candidates:
        report.priority = "investigate"
    elif report.recommendations:
        report.priority = "observe"
    return report
