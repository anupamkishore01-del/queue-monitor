"""Configuration and workload profiles for Queue Health Monitor."""

from __future__ import annotations

import os
from dataclasses import dataclass

JOB_TYPES: tuple[str, ...] = (
    "thesis_draft",
    "lab_manual",
    "poster_a1",
    "exam_packet",
    "syllabus_handout",
    "course_reader",
)

# Histogram buckets tuned for print-centre jobs:
# - 0.05s-0.5s: normal fast print jobs
# - 1.0s-5.0s: slowed worker or large poster/thesis jobs
# - 10.0s-160.0s: end-to-end latency under backlog or outage recovery
LATENCY_BUCKETS: tuple[float, ...] = (
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    20.0,
    40.0,
    80.0,
    160.0,
)

# Empty-queue convention: when queue depth is 0, oldest waiting age is 0.0s
# (rather than NaN or -1) so Prometheus alerts and Grafana panels stay deterministic.
EMPTY_QUEUE_OLDEST_AGE_SECONDS: float = 0.0

# Default queue-age alert threshold (seconds) used in rules & drill verification.
DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS: float = 8.0


@dataclass(frozen=True)
class PhaseSpec:
    """Definition of a single workload/failure phase."""

    name: str
    duration_seconds: float
    arrival_rate_per_sec: float
    worker_up: bool
    worker_delay_seconds: float
    transient_fail_prob: float
    permanent_fail_prob: float


@dataclass(frozen=True)
class Settings:
    """Runtime configuration loaded from environment variables."""

    redis_host: str = "127.0.0.1"
    redis_port: int = 6379
    redis_db: int = 0
    max_queue_size: int = 200
    max_retries: int = 2
    queue_key: str = "print:queue"
    dlq_key: str = "print:dlq"
    exporter_host: str = "127.0.0.1"
    exporter_port: int = 9101
    worker_metrics_host: str = "127.0.0.1"
    worker_metrics_port: int = 9102
    producer_metrics_host: str = "127.0.0.1"
    producer_metrics_port: int = 9103
    prometheus_url: str = "http://127.0.0.1:9090"
    grafana_url: str = "http://127.0.0.1:3000"
    drill_profile: str = "short"
    workload_seed: int = 42

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            redis_host=os.getenv("REDIS_HOST", "127.0.0.1"),
            redis_port=int(os.getenv("REDIS_PORT", "6379")),
            redis_db=int(os.getenv("REDIS_DB", "0")),
            max_queue_size=int(os.getenv("MAX_QUEUE_SIZE", "200")),
            max_retries=int(os.getenv("MAX_RETRIES", "2")),
            queue_key=os.getenv("QUEUE_KEY", "print:queue"),
            dlq_key=os.getenv("DLQ_KEY", "print:dlq"),
            exporter_host=os.getenv("EXPORTER_HOST", "127.0.0.1"),
            exporter_port=int(os.getenv("EXPORTER_PORT", "9101")),
            worker_metrics_host=os.getenv("WORKER_METRICS_HOST", "127.0.0.1"),
            worker_metrics_port=int(os.getenv("WORKER_METRICS_PORT", "9102")),
            producer_metrics_host=os.getenv("PRODUCER_METRICS_HOST", "127.0.0.1"),
            producer_metrics_port=int(os.getenv("PRODUCER_METRICS_PORT", "9103")),
            prometheus_url=os.getenv("PROMETHEUS_URL", "http://127.0.0.1:9090"),
            grafana_url=os.getenv("GRAFANA_URL", "http://127.0.0.1:3000"),
            drill_profile=os.getenv("DRILL_PROFILE", "short"),
            workload_seed=int(os.getenv("WORKLOAD_SEED", "42")),
        )


def get_drill_phases(profile: str = "short") -> list[PhaseSpec]:
    """Return ordered workload phases for the requested profile ('short' or 'extended')."""
    if profile == "short":
        return [
            PhaseSpec("steady", 8.0, 2.0, True, 0.12, 0.05, 0.02),
            PhaseSpec("burst", 5.0, 6.0, True, 0.12, 0.05, 0.02),
            PhaseSpec("slow", 10.0, 2.5, True, 1.10, 0.15, 0.05),
            PhaseSpec("stopped", 8.0, 2.0, False, 0.0, 0.0, 0.0),
            PhaseSpec("recovery", 14.0, 1.0, True, 0.08, 0.02, 0.01),
        ]
    if profile == "extended":
        return [
            PhaseSpec("steady", 30.0, 2.0, True, 0.12, 0.05, 0.02),
            PhaseSpec("burst", 15.0, 6.0, True, 0.12, 0.05, 0.02),
            PhaseSpec("slow", 45.0, 2.5, True, 1.20, 0.15, 0.05),
            PhaseSpec("stopped", 35.0, 2.0, False, 0.0, 0.0, 0.0),
            PhaseSpec("recovery", 55.0, 1.0, True, 0.08, 0.02, 0.01),
        ]
    raise ValueError(f"Unknown drill profile: {profile!r}. Expected 'short' or 'extended'.")
