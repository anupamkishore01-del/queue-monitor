"""Automated demo and verification runner for Queue Health Monitor."""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import time
from pathlib import Path

import requests

# Allow running directly without editable install
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from queue_monitor.config import DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS, Settings  # noqa: E402
from queue_monitor.simulator import run_phases, select_phases, write_timeline_and_report  # noqa: E402


def poll_http_ready(url: str, timeout_seconds: float = 15.0, interval: float = 0.5) -> bool:
    """Bounded polling for a local HTTP readiness endpoint."""
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            resp = requests.get(
                url,
                timeout=1.5,
                proxies={"http": None, "https": None},
            )
            if resp.status_code == 200:
                return True
        except requests.RequestException:
            pass
        time.sleep(interval)
    return False


def check_compose_if_available() -> str:
    if shutil.which("docker") is None:
        return "skipped (docker CLI not installed)"
    res = subprocess.run(
        ["docker", "compose", "config", "--quiet"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"docker compose config failed: {res.stderr.strip()}")
    return "passed"


def check_promtool_if_available() -> str:
    if shutil.which("promtool") is None:
        return "skipped (promtool CLI not installed)"
    res = subprocess.run(
        ["promtool", "test", "rules", str(ROOT / "prometheus" / "tests" / "alerts_test.yml")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"promtool test rules failed: {res.stderr.strip()}\n{res.stdout.strip()}")
    return "passed"


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Queue Health Monitor verification & demo")
    parser.add_argument("--profile", choices=["short", "extended"], default="short")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--local", action="store_true", default=True, help="Run in-process fakeredis mode")
    parser.add_argument("--serve-metrics", action="store_true", help="Expose /metrics on loopback")
    parser.add_argument("--speed", type=float, default=15.0, help="Speed multiplier for simulated sleeps")
    parser.add_argument(
        "--age-threshold",
        type=float,
        default=DEFAULT_OLDEST_AGE_THRESHOLD_SECONDS,
    )
    args = parser.parse_args()

    logs_dir = ROOT / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    timeline_path = logs_dir / "timeline.json"
    report_path = logs_dir / "incident-report.md"

    compose_status = check_compose_if_available()
    promtool_status = check_promtool_if_available()
    print(f"Compose check: {compose_status}")
    print(f"Promtool check: {promtool_status}")

    cfg = Settings(
        drill_profile=args.profile,
        workload_seed=args.seed,
    )
    phases = select_phases("drill", args.profile)
    summary = run_phases(
        phases=phases,
        cfg=cfg,
        use_fakeredis=args.local,
        serve_metrics=args.serve_metrics,
        age_threshold_seconds=args.age_threshold,
        speed_multiplier=args.speed,
    )
    write_timeline_and_report(summary, timeline_path, report_path)

    if args.serve_metrics:
        for port in (cfg.exporter_port, cfg.worker_metrics_port, cfg.producer_metrics_port):
            ready = poll_http_ready(f"http://127.0.0.1:{port}/metrics", timeout_seconds=5.0)
            if not ready:
                print(f"Scrape target on 127.0.0.1:{port} did not become ready; logs preserved in {logs_dir}")
                return 1

    print(f"Drill completed ({args.profile} profile, seed={args.seed}).")
    print(f"TTD={summary['time_to_detect_seconds']}s, TTR={summary['time_to_recover_seconds']}s")
    print(f"Timeline written to: {timeline_path}")
    print(f"Incident report written to: {report_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
