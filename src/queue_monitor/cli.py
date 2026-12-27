"""CLI entry point for Queue Health Monitor scenarios, drills, and local alert inspection."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import requests

from queue_monitor.config import DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS, Settings
from queue_monitor.exporter import run_exporter
from queue_monitor.simulator import run_phases, select_phases, write_timeline_and_report
from queue_monitor.worker import run_worker


def inspect_local_alerts(prometheus_url: str, timeout: float = 3.0) -> int:
    """Query Prometheus /api/v1/alerts on loopback and print active/pending/firing alerts."""
    url = f"{prometheus_url.rstrip('/')}/api/v1/alerts"
    try:
        resp = requests.get(url, timeout=timeout, proxies={"http": None, "https": None})
        resp.raise_for_status()
        payload = resp.json()
    except requests.RequestException as exc:
        print(f"Unable to reach Prometheus at {url}: {exc}", file=sys.stderr)
        return 1

    alerts = payload.get("data", {}).get("alerts", [])
    if not alerts:
        print("No pending or firing alerts.")
        return 0

    for alert in alerts:
        labels = alert.get("labels", {})
        annotations = alert.get("annotations", {})
        state = alert.get("state", "unknown").upper()
        name = labels.get("alertname", "unnamed")
        severity = labels.get("severity", "unknown")
        summary = annotations.get("summary", "")
        runbook = annotations.get("runbook_url", "")
        panel = annotations.get("dashboard_panel", "")
        print(f"[{state}] {name} (severity={severity}) - {summary}")
        if panel:
            print(f"  panel: {panel}")
        if runbook:
            print(f"  runbook: {runbook}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="queue-monitor",
        description="Queue Health Monitor CLI for college print centre observability lab.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    for cmd in ("drill", "scenario"):
        p = sub.add_parser(cmd, help=f"Run {'full 5-phase drill' if cmd == 'drill' else 'single phase'}")
        if cmd == "scenario":
            p.add_argument(
                "name",
                choices=["steady", "burst", "slow", "stopped", "recovery"],
                help="Scenario phase to execute",
            )
        p.add_argument("--profile", choices=["short", "extended"], default="short")
        p.add_argument("--seed", type=int, default=42)
        p.add_argument("--max-queue-size", type=int, default=200)
        p.add_argument(
            "--age-threshold",
            type=float,
            default=DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS,
            help="Oldest waiting job age threshold in seconds for TTD/TTR calculation",
        )
        p.add_argument(
            "--local",
            action="store_true",
            help="Use in-process fakeredis instead of external Redis",
        )
        p.add_argument(
            "--serve-metrics",
            action="store_true",
            help="Expose /metrics HTTP endpoints on 127.0.0.1:9101-9103 during run",
        )
        p.add_argument(
            "--speed",
            type=float,
            default=1.0,
            help="Simulation speed multiplier (>1.0 accelerates wall-clock sleeps)",
        )
        p.add_argument("--timeline-out", type=Path, default=Path("logs/timeline.json"))
        p.add_argument("--report-out", type=Path, default=Path("logs/incident-report.md"))

    alerts_p = sub.add_parser("alerts", help="Inspect firing/pending alerts from local Prometheus")
    alerts_p.add_argument("--prometheus-url", default="http://127.0.0.1:9090")

    sub.add_parser("exporter", help="Run standalone Redis queue exporter")
    worker_p = sub.add_parser("worker", help="Run standalone print job worker")
    worker_p.add_argument("--delay", type=float, default=0.12)

    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args(argv)
    base = Settings.from_env()

    if args.command == "exporter":
        run_exporter(base)
        return 0
    if args.command == "worker":
        run_worker(base, processing_delay=args.delay)
        return 0
    if args.command == "alerts":
        return inspect_local_alerts(args.prometheus_url)

    cfg = Settings(
        redis_host=base.redis_host,
        redis_port=base.redis_port,
        redis_db=base.redis_db,
        max_queue_size=args.max_queue_size,
        max_retries=base.max_retries,
        queue_key=base.queue_key,
        dlq_key=base.dlq_key,
        exporter_host=base.exporter_host,
        exporter_port=base.exporter_port,
        worker_metrics_host=base.worker_metrics_host,
        worker_metrics_port=base.worker_metrics_port,
        producer_metrics_host=base.producer_metrics_host,
        producer_metrics_port=base.producer_metrics_port,
        prometheus_url=base.prometheus_url,
        grafana_url=base.grafana_url,
        drill_profile=args.profile,
        workload_seed=args.seed,
    )
    scenario_name = "drill" if args.command == "drill" else args.name
    phases = select_phases(scenario_name, args.profile)
    summary = run_phases(
        phases=phases,
        cfg=cfg,
        use_fakeredis=args.local,
        serve_metrics=args.serve_metrics,
        age_threshold_seconds=args.age_threshold,
        speed_multiplier=args.speed,
    )
    write_timeline_and_report(summary, args.timeline_out, args.report_out)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
