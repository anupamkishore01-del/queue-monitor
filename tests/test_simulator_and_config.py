"""Integration and configuration validation tests for Queue Health Monitor."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

from queue_monitor.config import Settings, get_drill_phases
from queue_monitor.simulator import run_phases

ROOT = Path(__file__).resolve().parent.parent


def test_seeded_drill_reproducibility_and_recovery() -> None:
    cfg = Settings(drill_profile="short", workload_seed=42, max_queue_size=200)
    phases = get_drill_phases("short")

    run1 = run_phases(phases, cfg, use_fakeredis=True, age_threshold_seconds=8.0, speed_multiplier=50.0)
    run2 = run_phases(phases, cfg, use_fakeredis=True, age_threshold_seconds=8.0, speed_multiplier=50.0)

    assert [p["enqueued"] for p in run1["phases"]] == [p["enqueued"] for p in run2["phases"]]
    assert [p["completed"] for p in run1["phases"]] == [p["completed"] for p in run2["phases"]]
    assert run1["time_to_detect_seconds"] is not None
    assert run1["time_to_recover_seconds"] is not None

    recovery = next(p for p in run1["phases"] if p["name"] == "recovery")
    assert recovery["end_queue_depth"] <= 2


def test_docker_compose_binds_loopback_only() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    for svc_name, svc in compose["services"].items():
        for mapping in svc.get("ports", []):
            assert str(mapping).startswith("127.0.0.1:"), (
                f"Service {svc_name} port {mapping} must bind to 127.0.0.1"
            )


def test_prometheus_rules_and_test_suite_structure() -> None:
    rules_doc = yaml.safe_load((ROOT / "prometheus" / "rules" / "queue_alerts.yml").read_text(encoding="utf-8"))
    groups = {g["name"]: g["rules"] for g in rules_doc["groups"]}
    assert "queue_health_recording" in groups
    assert "queue_health_alerts" in groups

    alerts = {r["alert"]: r for r in groups["queue_health_alerts"]}
    expected = {"QueueOldestJobAgeHigh", "WorkerMissingWithBacklog", "JobFailureRatioHigh"}
    assert set(alerts.keys()) == expected
    for name, rule in alerts.items():
        assert "dashboard_panel" in rule["annotations"], f"{name} missing dashboard_panel"
        assert "runbook_url" in rule["annotations"], f"{name} missing runbook_url"

    tests_doc = yaml.safe_load((ROOT / "prometheus" / "tests" / "alerts_test.yml").read_text(encoding="utf-8"))
    assert len(tests_doc["tests"]) >= 5


def test_grafana_dashboard_provisioned_panels() -> None:
    dashboard = json.loads((ROOT / "grafana" / "dashboards" / "queue-health.json").read_text(encoding="utf-8"))
    assert dashboard["uid"] == "queue-health-monitor"
    assert len(dashboard["panels"]) == 6
    panel_ids = {p["id"] for p in dashboard["panels"]}
    assert panel_ids == {1, 2, 3, 4, 5, 6}
