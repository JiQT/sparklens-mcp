"""Compare completed runs on one History Server with no future observations."""

from collections import Counter
from datetime import datetime
from statistics import median


def _instant(value):
    return datetime.fromisoformat(value.replace("GMT", "+00:00"))


def measure(client, app, group):
    attempt = app.attempts[0]
    params = dict(app_id=app.id, app_attempt_id=attempt.attempt_id)
    jobs = [
        j for j in client.list_jobs(**params) if group is None or j.job_group == group
    ]
    if not jobs or any(j.status != "SUCCEEDED" for j in jobs):
        raise ValueError("no_successful_cohort")
    try:
        times = [
            (_instant(j.submission_time), _instant(j.completion_time)) for j in jobs
        ]
    except (ValueError, AttributeError) as exc:
        raise ValueError("invalid_job_time") from exc
    if any(b < a for a, b in times):
        raise ValueError("negative_job_time")
    elapsed = attempt.duration
    if group is not None:
        elapsed = round(
            (max(b for _, b in times) - min(a for a, _ in times)).total_seconds() * 1000
        )
    if not elapsed or elapsed <= 0:
        raise ValueError("invalid_duration")
    ids = {sid for j in jobs for sid in (j.stage_ids or [])}
    stages = {}
    for stage in client.list_stages(**params):
        if stage.stage_id in ids and stage.status == "COMPLETE":
            old = stages.get(stage.stage_id)
            if old is None or stage.attempt_id > old.attempt_id:
                stages[stage.stage_id] = stage
    metrics = {}
    for name in (
        "input_records",
        "shuffle_read_bytes",
        "executor_run_time",
        "jvm_gc_time",
        "disk_bytes_spilled",
        "num_tasks",
    ):
        values = [getattr(stage, name, None) for stage in stages.values()]
        if values and all(v is not None and v >= 0 for v in values):
            metrics[name] = sum(values)
    return dict(
        app_id=app.id,
        start_ms=attempt.start_time_epoch,
        ms=elapsed,
        metrics=metrics,
        stage_ids=sorted(stages),
        jobs=len(jobs),
    )


def compare(current, history, threshold_pct):
    result = dict(
        current=current,
        history=history,
        status="insufficient_history",
        threshold_pct=threshold_pct,
        baseline_ms=None,
        p95_ms=None,
        change_pct=None,
        metric_changes={},
    )
    if len(history) < 3:
        return result
    times = sorted(x["ms"] for x in history)
    center = median(times)
    mad = median(abs(x - center) for x in times)
    change = 100 * (current["ms"] - center) / center
    cutoff = max(center + center * threshold_pct / 100, center + 3 * 1.4826 * mad)
    result.update(
        baseline_ms=center,
        p95_ms=times[(95 * len(times) - 1) // 100],
        mad_ms=mad,
        cutoff_ms=round(cutoff, 2),
        change_pct=round(change, 2),
        status="regressed"
        if current["ms"] >= cutoff
        else "watch"
        if change >= threshold_pct
        else "within_threshold",
    )
    for key, value in current["metrics"].items():
        series = [x["metrics"][key] for x in history if key in x["metrics"]]
        if len(series) < 3:
            continue
        base = median(series)
        result["metric_changes"][key] = dict(
            current=value,
            baseline=base,
            delta_pct=round(100 * (value / base - 1), 2) if base else None,
        )
    return result


def analyze_history(
    client,
    app_id,
    window=7,
    threshold_pct=20,
    baseline_name=None,
    job_group=None,
    baseline_group=None,
):
    if not 3 <= window <= 30 or not 0 < threshold_pct <= 1000:
        raise ValueError("window must be 3..30 and threshold_pct in (0, 1000]")
    if baseline_group is not None and not job_group:
        raise ValueError("baseline_group requires job_group")
    target = client.get_application(app_id)
    if (
        not target.attempts
        or not target.attempts[0].completed
        or not target.attempts[0].start_time_epoch
    ):
        raise ValueError("Select a completed application with a valid start time")
    name = baseline_name or target.name
    excluded = Counter()
    cutoff = target.attempts[0].start_time_epoch
    candidates = []
    for app in client.list_applications(status=["completed"]):
        if app.id == target.id or app.name != name or not app.attempts:
            continue
        a = app.attempts[0]
        if (
            not a.completed
            or not a.end_time_epoch
            or not a.start_time_epoch
            or a.end_time_epoch > cutoff
            or a.end_time_epoch <= a.start_time_epoch
        ):
            continue
        if a.app_spark_version != target.attempts[0].app_spark_version:
            excluded["spark_version"] += 1
            continue
        candidates.append(app)
    samples = []
    for app in sorted(
        candidates, key=lambda a: a.attempts[0].end_time_epoch, reverse=True
    )[: window * 2]:
        if len(samples) == window:
            break
        try:
            samples.append(measure(client, app, baseline_group or job_group))
        except ValueError as exc:
            excluded[str(exc)] += 1
    try:
        current = measure(client, target, job_group)
    except ValueError as exc:
        return dict(
            status="invalid_target",
            reason=str(exc),
            history=samples[::-1],
            excluded=dict(excluded),
        )
    return dict(
        **compare(current, samples[::-1], threshold_pct),
        excluded=dict(excluded),
        baseline_name=name,
        job_group=job_group,
        baseline_group=baseline_group or job_group,
        scope="job_group" if job_group else "application",
        window=window,
    )
