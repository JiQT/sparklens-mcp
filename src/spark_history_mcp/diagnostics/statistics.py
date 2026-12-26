"""Distribution statistics over complete, non-negative task metrics."""

from statistics import median

from .models import Distribution


def summarize(values: list[int | None]) -> Distribution | None:
    valid = [v for v in values if v is not None and v >= 0]
    if not valid or len(valid) != len(values):
        return None
    total = sum(valid)
    peak = max(valid)
    return Distribution(
        median=median(valid),
        maximum=peak,
        nonzero_fraction=sum(v > 0 for v in valid) / len(valid),
        peak_share=peak / total if total else None,
    )
