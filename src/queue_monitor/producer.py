"""Seeded print job producer for the college print centre."""

from __future__ import annotations

import random
import time
from typing import Callable

from queue_monitor.config import JOB_TYPES
from queue_monitor.metrics import ProducerMetrics
from queue_monitor.models import PrintJob
from queue_monitor.queue_store import RedisPrintQueue


class PrintJobProducer:
    """Generates deterministic college print jobs and enqueues them into Redis."""

    def __init__(
        self,
        queue: RedisPrintQueue,
        metrics: ProducerMetrics,
        seed: int = 42,
        max_retries: int = 2,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.queue = queue
        self.metrics = metrics
        self.rng = random.Random(seed)
        self.max_retries = max_retries
        self.clock = clock
        self._seq = 0

    def next_job(
        self,
        transient_fail_prob: float = 0.05,
        permanent_fail_prob: float = 0.02,
    ) -> PrintJob:
        """Create the next deterministic PrintJob."""
        self._seq += 1
        job_type = self.rng.choice(JOB_TYPES)
        pages = self.rng.randint(2, 120)
        roll = self.rng.random()
        if roll < permanent_fail_prob:
            fail_mode = "permanent"
        elif roll < permanent_fail_prob + transient_fail_prob:
            fail_mode = "transient"
        else:
            fail_mode = "none"

        return PrintJob(
            job_id=f"job-{self._seq:06d}",
            job_type=job_type,
            pages=pages,
            enqueued_at=self.clock(),
            attempts=0,
            max_retries=self.max_retries,
            fail_mode=fail_mode,
        )

    def produce_one(
        self,
        transient_fail_prob: float = 0.05,
        permanent_fail_prob: float = 0.02,
    ) -> bool:
        """Generate and enqueue one print job, updating Prometheus counters."""
        job = self.next_job(
            transient_fail_prob=transient_fail_prob,
            permanent_fail_prob=permanent_fail_prob,
        )
        accepted = self.queue.enqueue(job)
        if accepted:
            self.metrics.enqueued_total.labels(job_type=job.job_type).inc()
        else:
            self.metrics.rejected_total.labels(reason="queue_full").inc()
        return accepted
