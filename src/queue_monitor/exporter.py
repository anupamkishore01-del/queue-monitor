"""Independent queue metrics exporter.

Reads Redis directly so queue depth and oldest waiting job age remain observable
even when the print worker process is stopped or unreachable.
"""

from __future__ import annotations

import logging
import signal
import time

import redis
from prometheus_client import start_http_server

from queue_monitor.config import EMPTY_QUEUE_OLDEST_AGE_SECONDS, Settings
from queue_monitor.metrics import QueueExporterMetrics
from queue_monitor.queue_store import RedisPrintQueue

logger = logging.getLogger(__name__)


def collect_queue_snapshot(queue: RedisPrintQueue, metrics: QueueExporterMetrics) -> None:
    """Sample Redis queue depth, DLQ depth, and oldest waiting job age."""
    try:
        depth = queue.depth()
        dlq_depth = queue.dlq_depth()
        oldest_age = queue.oldest_waiting_age_seconds()
        metrics.queue_depth.set(depth)
        metrics.dlq_depth.set(dlq_depth)
        metrics.oldest_age_seconds.set(oldest_age)
        metrics.exporter_up.set(1)
    except redis.RedisError as exc:
        logger.warning("Redis unreachable during queue snapshot: %s", exc)
        metrics.exporter_up.set(0)
        metrics.oldest_age_seconds.set(EMPTY_QUEUE_OLDEST_AGE_SECONDS)


def run_exporter(settings: Settings | None = None, poll_interval: float = 1.0) -> None:
    """Run the standalone queue exporter HTTP server bound to loopback."""
    cfg = settings or Settings.from_env()
    client = redis.Redis(host=cfg.redis_host, port=cfg.redis_port, db=cfg.redis_db)
    queue = RedisPrintQueue(
        client=client,
        queue_key=cfg.queue_key,
        dlq_key=cfg.dlq_key,
        max_size=cfg.max_queue_size,
    )
    metrics = QueueExporterMetrics()
    start_http_server(cfg.exporter_port, addr=cfg.exporter_host, registry=metrics.registry)
    logger.info(
        "Queue exporter listening on http://%s:%d/metrics",
        cfg.exporter_host,
        cfg.exporter_port,
    )

    running = True

    def _stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    while running:
        collect_queue_snapshot(queue, metrics)
        time.sleep(poll_interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_exporter()
