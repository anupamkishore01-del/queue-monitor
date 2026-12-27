"""Reproducible workload & fault-injection runner for Queue Health Monitor."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict
from pathlib import Path

import fakeredis
import redis
from prometheus_client import start_http_server

from queue_monitor.config import (
    DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS,
    PhaseSpec,
    Settings,
    get_drill_phases,
)
from queue_monitor.exporter import collect_queue_snapshot
from queue_monitor.metrics import ProducerMetrics, QueueExporterMetrics, WorkerMetrics
from queue_monitor.models import PhaseRecord
from queue_monitor.producer import PrintJobProducer
from queue_monitor.queue_store import RedisPrintQueue
from queue_monitor.worker import PrintJobWorker

logger = logging.getLogger(__name__)


def _connect_redis(cfg: Settings, use_fakeredis: bool) -> redis.Redis:
    if use_fakeredis:
        return fakeredis.FakeRedis()
    client = redis.Redis(host=cfg.redis_host, port=cfg.redis_port, db=cfg.redis_db)
    client.ping()
    return client


def run_phases(
    phases: list[PhaseSpec],
    cfg: Settings,
    use_fakeredis: bool = True,
    serve_metrics: bool = False,
    age_threshold_seconds: float = DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS,
    speed_multiplier: float = 1.0,
) -> dict:
    """Execute workload phases sequentially and return timeline + incident summary.

    When speed_multiplier > 1.0 (e.g. for fast unit/CI tests), wall-clock sleeps
    are scaled down while simulated timestamps advance at real-time pace.
    """
    client = _connect_redis(cfg, use_fakeredis=use_fakeredis)
    queue_metrics = QueueExporterMetrics()
    producer_metrics = ProducerMetrics()
    worker_metrics = WorkerMetrics()

    if serve_metrics:
        start_http_server(cfg.exporter_port, addr=cfg.exporter_host, registry=queue_metrics.registry)
        start_http_server(cfg.worker_metrics_port, addr=cfg.worker_metrics_host, registry=worker_metrics.registry)
        start_http_server(
            cfg.producer_metrics_port,
            addr=cfg.producer_metrics_host,
            registry=producer_metrics.registry,
        )

    sim_now = time.time()

    def clock() -> float:
        return sim_now

    def sleeper(seconds: float) -> None:
        nonlocal sim_now
        sim_now += seconds
        if speed_multiplier <= 1.0:
            time.sleep(seconds)
        else:
            time.sleep(seconds / speed_multiplier)

    queue = RedisPrintQueue(
        client=client,
        queue_key=cfg.queue_key,
        dlq_key=cfg.dlq_key,
        max_size=cfg.max_queue_size,
        clock=clock,
    )
    queue.clear()

    producer = PrintJobProducer(
        queue=queue,
        metrics=producer_metrics,
        seed=cfg.workload_seed,
        max_retries=cfg.max_retries,
        clock=clock,
    )
    worker = PrintJobWorker(
        queue=queue,
        metrics=worker_metrics,
        clock=clock,
        sleeper=sleeper,
    )

    records: list[PhaseRecord] = []
    first_breach_at: float | None = None
    recovered_at: float | None = None
    tick_step = 0.25

    for phase in phases:
        phase_start = sim_now
        phase_end_target = phase_start + phase.duration_seconds
        next_arrival = phase_start
        arrival_interval = 1.0 / phase.arrival_rate_per_sec if phase.arrival_rate_per_sec > 0 else 9999.0

        enqueued = 0
        rejected = 0
        completed = 0
        retried = 0
        failed = 0
        max_oldest_age = 0.0

        worker.heartbeat(up=phase.worker_up)

        while sim_now < phase_end_target:
            while next_arrival <= sim_now and sim_now < phase_end_target:
                ok = producer.produce_one(
                    transient_fail_prob=phase.transient_fail_prob,
                    permanent_fail_prob=phase.permanent_fail_prob,
                )
                if ok:
                    enqueued += 1
                else:
                    rejected += 1
                next_arrival += arrival_interval

            if phase.worker_up:
                outcome = worker.process_one(processing_delay=phase.worker_delay_seconds)
                if outcome == "completed":
                    completed += 1
                elif outcome == "retried":
                    retried += 1
                elif outcome == "failed":
                    failed += 1
                elif outcome == "idle":
                    sleeper(min(tick_step, max(0.01, phase_end_target - sim_now)))
            else:
                worker.heartbeat(up=False)
                sleeper(min(tick_step, max(0.01, phase_end_target - sim_now)))

            collect_queue_snapshot(queue, queue_metrics)
            current_age = queue.oldest_waiting_age_seconds(now=sim_now)
            max_oldest_age = max(max_oldest_age, current_age)

            if first_breach_at is None and current_age > age_threshold_seconds:
                first_breach_at = sim_now
            elif (
                first_breach_at is not None
                and recovered_at is None
                and phase.name == "recovery"
                and current_age <= age_threshold_seconds
                and queue.depth() <= 2
            ):
                recovered_at = sim_now

        collect_queue_snapshot(queue, queue_metrics)
        end_depth = queue.depth()
        end_age = queue.oldest_waiting_age_seconds(now=sim_now)
        max_oldest_age = max(max_oldest_age, end_age)

        records.append(
            PhaseRecord(
                name=phase.name,
                started_at=round(phase_start, 3),
                ended_at=round(sim_now, 3),
                duration_seconds=round(sim_now - phase_start, 3),
                enqueued=enqueued,
                rejected=rejected,
                completed=completed,
                retried=retried,
                failed=failed,
                end_queue_depth=end_depth,
                end_oldest_age_seconds=round(end_age, 3),
                max_oldest_age_seconds=round(max_oldest_age, 3),
                worker_up=phase.worker_up,
            )
        )

    ttd_seconds = round(first_breach_at - records[0].started_at, 3) if first_breach_at else None
    ttr_seconds = (
        round(recovered_at - first_breach_at, 3)
        if (first_breach_at is not None and recovered_at is not None)
        else None
    )

    return {
        "profile": cfg.drill_profile,
        "seed": cfg.workload_seed,
        "max_queue_size": cfg.max_queue_size,
        "age_threshold_seconds": age_threshold_seconds,
        "first_breach_at": round(first_breach_at, 3) if first_breach_at else None,
        "recovered_at": round(recovered_at, 3) if recovered_at else None,
        "time_to_detect_seconds": ttd_seconds,
        "time_to_recover_seconds": ttr_seconds,
        "phases": [asdict(r) for r in records],
    }


def write_timeline_and_report(summary: dict, timeline_path: Path, report_path: Path) -> None:
    """Persist timeline JSON and a concise Markdown incident report."""
    timeline_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    timeline_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    phases = summary["phases"]
    steady = next((p for p in phases if p["name"] == "steady"), phases[0])
    degraded = [p for p in phases if p["name"] in ("slow", "stopped")]
    peak_age = max(p["max_oldest_age_seconds"] for p in phases)
    peak_depth = max(p["end_queue_depth"] for p in phases)

    lines = [
        "# Queue Health Monitor — Incident Report",
        "",
        f"- **Profile**: `{summary['profile']}` "
        f"(seed `{summary['seed']}`, max queue `{summary['max_queue_size']}`)",
        f"- **Oldest-Job Age Threshold**: `{summary['age_threshold_seconds']}s`",
        f"- **Time to Detect (from drill start to threshold breach)**: `{summary['time_to_detect_seconds']}s`",
        f"- **Time to Recover (from breach to recovery drain)**: `{summary['time_to_recover_seconds']}s`",
        f"- **Peak Oldest Waiting Age**: `{peak_age}s` | **Peak End-of-Phase Queue Depth**: `{peak_depth}`",
        "",
        "## Normal vs Degradation Comparison",
        "",
        f"- **Normal (`steady`)**: `{steady['completed']}` completed, "
        f"end queue depth `{steady['end_queue_depth']}`, "
        f"max oldest age `{steady['max_oldest_age_seconds']}s`.",
    ]
    for p in degraded:
        lines.append(
            f"- **Degraded (`{p['name']}`)**: worker_up=`{p['worker_up']}`, "
            f"`{p['completed']}` completed, `{p['retried']}` retried, `{p['failed']}` failed, "
            f"end queue depth `{p['end_queue_depth']}`, max oldest age `{p['max_oldest_age_seconds']}s`."
        )

    lines.extend(
        [
            "",
            "## Phase Timeline",
            "",
            "| Phase | Duration (s) | Enqueued | Completed | Retried | Failed | "
            "End Depth | Max Oldest Age (s) | Worker Up |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---|",
        ]
    )
    for p in phases:
        lines.append(
            f"| {p['name']} | {p['duration_seconds']} | {p['enqueued']} | "
            f"{p['completed']} | {p['retried']} | {p['failed']} | "
            f"{p['end_queue_depth']} | {p['max_oldest_age_seconds']} | {p['worker_up']} |"
        )

    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def select_phases(scenario: str, profile: str) -> list[PhaseSpec]:
    all_phases = get_drill_phases(profile)
    if scenario == "drill":
        return all_phases
    matched = [p for p in all_phases if p.name == scenario]
    if not matched:
        raise ValueError(f"Unknown scenario: {scenario!r}")
    return matched
