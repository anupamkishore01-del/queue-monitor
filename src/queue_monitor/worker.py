"""Print job worker with heartbeat, retry retention, and latency instrumentation."""

from __future__ import annotations

import logging
import signal
import time
from typing import Callable

import redis
from prometheus_client import start_http_server

from queue_monitor.config import Settings
from queue_monitor.metrics import WorkerMetrics
from queue_monitor.queue_store import RedisPrintQueue

logger = logging.getLogger(__name__)


class PrintJobWorker:
    """Processes print jobs from Redis and records completion, retry, and failure metrics."""

    def __init__(
        self,
        queue: RedisPrintQueue,
        metrics: WorkerMetrics,
        clock: Callable[[], float] = time.time,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.queue = queue
        self.metrics = metrics
        self.clock = clock
        self.sleeper = sleeper

    def heartbeat(self, up: bool = True) -> None:
        """Update worker availability and heartbeat timestamp."""
        self.metrics.worker_up.set(1 if up else 0)
        if up:
            self.metrics.last_heartbeat_timestamp_seconds.set(self.clock())

    def process_one(self, processing_delay: float = 0.12) -> str:
        """Pop and process a single print job.

        Returns one of: 'idle', 'completed', 'retried', 'failed'.
        """
        self.heartbeat(up=True)
        job = self.queue.pop_next()
        if job is None:
            return "idle"

        start = self.clock()
        if processing_delay > 0:
            self.sleeper(processing_delay)
        proc_elapsed = max(0.001, self.clock() - start)
        self.metrics.processing_duration_seconds.labels(job_type=job.job_type).observe(proc_elapsed)

        if job.fail_mode == "permanent":
            self.queue.send_to_dlq(job)
            self.metrics.failed_total.labels(
                job_type=job.job_type,
                reason="corrupt_pdf",
            ).inc()
            return "failed"

        if job.fail_mode == "transient" and job.attempts < job.max_retries:
            self.queue.requeue_retry(job)
            self.metrics.retried_total.labels(job_type=job.job_type).inc()
            return "retried"

        if job.fail_mode == "transient":
            self.queue.send_to_dlq(job)
            self.metrics.failed_total.labels(
                job_type=job.job_type,
                reason="retries_exhausted",
            ).inc()
            return "failed"

        e2e_elapsed = max(0.001, self.clock() - job.enqueued_at)
        self.metrics.e2e_latency_seconds.labels(job_type=job.job_type).observe(e2e_elapsed)
        self.metrics.completed_total.labels(job_type=job.job_type).inc()
        return "completed"


def run_worker(settings: Settings | None = None, processing_delay: float = 0.12) -> None:
    """Run the standalone print worker loop with Prometheus metrics on loopback."""
    cfg = settings or Settings.from_env()
    client = redis.Redis(host=cfg.redis_host, port=cfg.redis_port, db=cfg.redis_db)
    queue = RedisPrintQueue(
        client=client,
        queue_key=cfg.queue_key,
        dlq_key=cfg.dlq_key,
        max_size=cfg.max_queue_size,
    )
    metrics = WorkerMetrics()
    worker = PrintJobWorker(queue=queue, metrics=metrics)
    start_http_server(
        cfg.worker_metrics_port,
        addr=cfg.worker_metrics_host,
        registry=metrics.registry,
    )
    logger.info(
        "Print worker metrics listening on http://%s:%d/metrics",
        cfg.worker_metrics_host,
        cfg.worker_metrics_port,
    )

    running = True

    def _stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        while running:
            outcome = worker.process_one(processing_delay=processing_delay)
            if outcome == "idle":
                time.sleep(0.1)
    finally:
        worker.heartbeat(up=False)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_worker()
