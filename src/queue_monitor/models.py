"""Data models for print jobs and scenario timelines."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass


@dataclass
class PrintJob:
    """Represents a single print job in the college print centre queue."""

    job_id: str
    job_type: str
    pages: int
    enqueued_at: float
    attempts: int = 0
    max_retries: int = 2
    fail_mode: str = "none"  # "none" | "transient" | "permanent"

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))

    @classmethod
    def from_json(cls, raw: str | bytes) -> PrintJob:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        data = json.loads(text)
        return cls(**data)

    def with_retry(self) -> PrintJob:
        """Return a copy for retry while preserving the original enqueued_at timestamp."""
        # Deliberately retain enqueued_at so end-to-end latency and oldest-job age
        # reflect true customer wait time rather than resetting on retry.
        return PrintJob(
            job_id=self.job_id,
            job_type=self.job_type,
            pages=self.pages,
            enqueued_at=self.enqueued_at,
            attempts=self.attempts + 1,
            max_retries=self.max_retries,
            fail_mode="none" if self.fail_mode == "transient" else self.fail_mode,
        )


@dataclass
class PhaseRecord:
    """Actual recorded start/end timestamps and summary counts for a drill phase."""

    name: str
    started_at: float
    ended_at: float
    duration_seconds: float
    enqueued: int
    rejected: int
    completed: int
    retried: int
    failed: int
    end_queue_depth: int
    end_oldest_age_seconds: float
    max_oldest_age_seconds: float
    worker_up: bool
