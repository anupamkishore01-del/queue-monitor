"""Prometheus metric definitions for queue exporter, producer, and worker."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from queue_monitor.config import EMPTY_QUEUE_OLDEST_AGE_SECONDS, LATENCY_BUCKETS


class QueueExporterMetrics:
    """Queue-level metrics observable independently of the worker."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.queue_depth = Gauge(
            "print_queue_depth",
            "Current number of print jobs waiting in the Redis queue",
            registry=self.registry,
        )
        self.oldest_age_seconds = Gauge(
            "print_queue_oldest_age_seconds",
            "Age in seconds of the oldest waiting print job (0.0 when queue is empty)",
            registry=self.registry,
        )
        self.dlq_depth = Gauge(
            "print_queue_dlq_depth",
            "Number of permanently failed print jobs in the dead-letter list",
            registry=self.registry,
        )
        self.exporter_up = Gauge(
            "print_queue_exporter_up",
            "1 if the independent queue exporter can reach Redis, 0 otherwise",
            registry=self.registry,
        )
        self.oldest_age_seconds.set(EMPTY_QUEUE_OLDEST_AGE_SECONDS)
        self.queue_depth.set(0)
        self.dlq_depth.set(0)
        self.exporter_up.set(1)


class ProducerMetrics:
    """Metrics emitted by the print job producer."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.enqueued_total = Counter(
            "print_jobs_enqueued_total",
            "Total print jobs accepted into the queue",
            labelnames=("job_type",),
            registry=self.registry,
        )
        self.rejected_total = Counter(
            "print_jobs_rejected_total",
            "Total print jobs rejected (e.g., queue full)",
            labelnames=("reason",),
            registry=self.registry,
        )


class WorkerMetrics:
    """Metrics emitted by the print job worker."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.completed_total = Counter(
            "print_jobs_completed_total",
            "Total print jobs completed successfully",
            labelnames=("job_type",),
            registry=self.registry,
        )
        self.retried_total = Counter(
            "print_jobs_retried_total",
            "Total print job retry attempts",
            labelnames=("job_type",),
            registry=self.registry,
        )
        self.failed_total = Counter(
            "print_jobs_failed_total",
            "Total print jobs permanently failed",
            labelnames=("job_type", "reason"),
            registry=self.registry,
        )
        self.processing_duration_seconds = Histogram(
            "print_job_processing_duration_seconds",
            "Time spent by the worker processing a single print job attempt",
            labelnames=("job_type",),
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.e2e_latency_seconds = Histogram(
            "print_job_e2e_latency_seconds",
            "End-to-end latency from original enqueue timestamp to job completion",
            labelnames=("job_type",),
            buckets=LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.worker_up = Gauge(
            "print_worker_up",
            "Worker availability heartbeat (1 = running, 0 = stopped)",
            registry=self.registry,
        )
        self.last_heartbeat_timestamp_seconds = Gauge(
            "print_worker_last_heartbeat_timestamp_seconds",
            "Unix timestamp of the last worker heartbeat",
            registry=self.registry,
        )
        self.worker_up.set(0)
