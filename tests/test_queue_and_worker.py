"""Unit tests for RedisPrintQueue, PrintJobProducer, PrintJobWorker, and independent exporter."""

from __future__ import annotations

import fakeredis

from queue_monitor.config import EMPTY_QUEUE_OLDEST_AGE_SECONDS
from queue_monitor.exporter import collect_queue_snapshot
from queue_monitor.metrics import ProducerMetrics, QueueExporterMetrics, WorkerMetrics
from queue_monitor.models import PrintJob
from queue_monitor.producer import PrintJobProducer
from queue_monitor.queue_store import RedisPrintQueue
from queue_monitor.worker import PrintJobWorker


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_empty_queue_oldest_age_convention() -> None:
    clock = FakeClock()
    queue = RedisPrintQueue(fakeredis.FakeRedis(), max_size=10, clock=clock)
    assert queue.depth() == 0
    assert queue.oldest_waiting_age_seconds() == EMPTY_QUEUE_OLDEST_AGE_SECONDS


def test_bounded_queue_rejects_when_full() -> None:
    clock = FakeClock()
    queue = RedisPrintQueue(fakeredis.FakeRedis(), max_size=2, clock=clock)
    metrics = ProducerMetrics()
    producer = PrintJobProducer(queue=queue, metrics=metrics, seed=7, clock=clock)

    assert producer.produce_one(0.0, 0.0) is True
    assert producer.produce_one(0.0, 0.0) is True
    assert producer.produce_one(0.0, 0.0) is False
    assert queue.depth() == 2
    assert metrics.rejected_total.labels(reason="queue_full")._value.get() == 1.0


def test_retry_retains_original_enqueued_timestamp() -> None:
    clock = FakeClock(1000.0)
    queue = RedisPrintQueue(fakeredis.FakeRedis(), max_size=10, clock=clock)
    worker_metrics = WorkerMetrics()
    worker = PrintJobWorker(
        queue=queue,
        metrics=worker_metrics,
        clock=clock,
        sleeper=clock.advance,
    )

    job = PrintJob(
        job_id="job-retry-1",
        job_type="thesis_draft",
        pages=25,
        enqueued_at=1000.0,
        attempts=0,
        max_retries=2,
        fail_mode="transient",
    )
    queue.enqueue(job)

    clock.advance(5.0)
    outcome1 = worker.process_one(processing_delay=1.0)
    assert outcome1 == "retried"
    assert queue.depth() == 1
    assert worker_metrics.retried_total.labels(job_type="thesis_draft")._value.get() == 1.0

    # Even after retry, oldest waiting age is measured from original enqueued_at=1000.0
    assert queue.oldest_waiting_age_seconds() == 6.0

    outcome2 = worker.process_one(processing_delay=1.0)
    assert outcome2 == "completed"
    assert queue.depth() == 0
    assert worker_metrics.completed_total.labels(job_type="thesis_draft")._value.get() == 1.0


def test_permanent_failure_moves_to_dlq() -> None:
    clock = FakeClock(500.0)
    queue = RedisPrintQueue(fakeredis.FakeRedis(), max_size=10, clock=clock)
    worker_metrics = WorkerMetrics()
    worker = PrintJobWorker(queue=queue, metrics=worker_metrics, clock=clock, sleeper=clock.advance)

    job = PrintJob(
        job_id="job-bad-1",
        job_type="poster_a1",
        pages=1,
        enqueued_at=500.0,
        fail_mode="permanent",
    )
    queue.enqueue(job)
    assert worker.process_one(processing_delay=0.1) == "failed"
    assert queue.depth() == 0
    assert queue.dlq_depth() == 1
    assert worker_metrics.failed_total.labels(job_type="poster_a1", reason="corrupt_pdf")._value.get() == 1.0


def test_exporter_observes_queue_independently_when_worker_down() -> None:
    clock = FakeClock(2000.0)
    client = fakeredis.FakeRedis()
    queue = RedisPrintQueue(client, max_size=10, clock=clock)
    exporter_metrics = QueueExporterMetrics()
    worker_metrics = WorkerMetrics()
    worker_metrics.worker_up.set(0)

    queue.enqueue(PrintJob("j1", "exam_packet", 10, enqueued_at=2000.0))
    clock.advance(12.5)
    collect_queue_snapshot(queue, exporter_metrics)

    assert exporter_metrics.queue_depth._value.get() == 1.0
    assert exporter_metrics.oldest_age_seconds._value.get() == 12.5
    assert worker_metrics.worker_up._value.get() == 0.0


def test_depth_falls_while_oldest_job_gets_older() -> None:
    """Demonstrates how queue depth can drop while oldest waiting age keeps climbing."""
    clock = FakeClock(3000.0)
    queue = RedisPrintQueue(fakeredis.FakeRedis(), max_size=10, clock=clock)
    worker_metrics = WorkerMetrics()
    worker = PrintJobWorker(queue=queue, metrics=worker_metrics, clock=clock, sleeper=clock.advance)

    # Enqueue 3 jobs: j1 is transient-failing (will retry & keep enqueued_at=3000), j2 & j3 succeed.
    queue.enqueue(PrintJob("j1", "thesis_draft", 20, enqueued_at=3000.0, fail_mode="transient"))
    queue.enqueue(PrintJob("j2", "lab_manual", 5, enqueued_at=3001.0, fail_mode="none"))
    queue.enqueue(PrintJob("j3", "lab_manual", 5, enqueued_at=3002.0, fail_mode="none"))

    clock.advance(3.0)  # now = 3003.0
    assert queue.depth() == 3
    assert queue.oldest_waiting_age_seconds() == 3.0

    # j1 fails transiently and is retried to the tail (retaining enqueued_at=3000.0)
    assert worker.process_one(processing_delay=0.5) == "retried"
    # j2 completes -> depth drops from 3 to 2!
    assert worker.process_one(processing_delay=0.5) == "completed"
    assert queue.depth() == 2
    # Yet oldest waiting job is still j1 (enqueued_at=3000.0), so age grew from 3.0s to 4.0s.
    assert queue.oldest_waiting_age_seconds() == 4.0
