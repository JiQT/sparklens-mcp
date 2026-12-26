"""Typed configuration and evidence for one stage attempt."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class SkewConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)
    min_tasks: int = Field(default=5, ge=2)
    volume_threshold: float = Field(default=3, gt=1)
    slow_threshold: float = Field(default=2, gt=1)
    min_excess_ms: int = Field(default=100, ge=1)
    min_executor_samples: int = Field(default=3, ge=2)


class Distribution(BaseModel):
    median: float
    maximum: int
    nonzero_fraction: float
    peak_share: float | None


class PartitionEvidence(BaseModel):
    partition_id: int
    executor_id: str | None
    ratios: dict[str, float]
    hot_metrics: list[str]
    slow: bool | None
    gc_fraction: float | None
    memory_spill_bytes: int | None
    disk_spill_bytes: int | None
    fetch_wait_ms: int | None
    runtime_ms: int | None = None
    excess_ms: float | None = None
    cpu_fraction: float | None = None
    signals: list[str] = Field(default_factory=list)


class SkewReport(BaseModel):
    status: Literal[
        "insufficient_data", "single_partition", "skew_detected", "no_skew_detected"
    ]
    partitions: int
    config: SkewConfig
    reasons: list[str] = Field(default_factory=list)
    distributions: dict[str, Distribution] = Field(default_factory=dict)
    evidence: list[PartitionEvidence] = Field(default_factory=list)
    executor_medians_ms: dict[str, float] = Field(default_factory=dict)
    executor_samples: dict[str, int] = Field(default_factory=dict)
    priority: Literal["none", "observe", "investigate", "high"] = "none"
    executor_candidates: list[str] = Field(default_factory=list)
    recommendations: dict[str, str] = Field(default_factory=dict)
