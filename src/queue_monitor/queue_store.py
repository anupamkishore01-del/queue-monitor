"""Redis-backed print job queue with bounded size and independent age inspection."""

from __future__ import annotations

import time
from typing import Callable

import redis

from queue_monitor.config import EMPTY_QUEUE_OLDEST_AGE_SECONDS
from queue_monitor.models import PrintJob


class RedisPrintQueue:
    """FIFO Redis list queue with bounded capacity and DLQ for failed jobs."""

    def __init__(
        self,
        client: redis.Redis,
        queue_key: str = "print:queue",
        dlq_key: str = "print:dlq",
        max_size: int = 200,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.queue_key = queue_key
        self.dlq_key = dlq_key
        self.max_size = max_size
        self.clock = clock

    def depth(self) -> int:
        return int(self.client.llen(self.queue_key))

    def dlq_depth(self) -> int:
        return int(self.client.llen(self.dlq_key))

    def enqueue(self, job: PrintJob) -> bool:
        """Push a job to the tail of the queue if below max_size. Returns True if accepted."""
        if self.depth() >= self.max_size:
            return False
        self.client.rpush(self.queue_key, job.to_json())
        return True

    def requeue_retry(self, job: PrintJob) -> bool:
        """Re-enqueue a failed job for retry, retaining its original enqueued_at timestamp."""
        retried = job.with_retry()
        self.client.rpush(self.queue_key, retried.to_json())
        return True

    def send_to_dlq(self, job: PrintJob) -> None:
        """Move a permanently failed job to the dead-letter list."""
        self.client.rpush(self.dlq_key, job.to_json())

    def pop_next(self) -> PrintJob | None:
        """Pop the oldest-in-FIFO job from the head of the queue, or None if empty."""
        raw = self.client.lpop(self.queue_key)
        if raw is None:
            return None
        return PrintJob.from_json(raw)

    def oldest_waiting_age_seconds(self, now: float | None = None) -> float:
        """Return age in seconds of the oldest waiting job, or 0.0 when empty.

        Scans the bounded queue rather than checking only index 0 because retried
        jobs are pushed to the tail while retaining their original enqueued_at.
        """
        items = self.client.lrange(self.queue_key, 0, -1)
        if not items:
            return EMPTY_QUEUE_OLDEST_AGE_SECONDS
        current = self.clock() if now is None else now
        oldest_ts = min(PrintJob.from_json(raw).enqueued_at for raw in items)
        return max(0.0, current - oldest_ts)

    def clear(self) -> None:
        """Remove all jobs from the queue and DLQ."""
        self.client.delete(self.queue_key, self.dlq_key)
