# Queue Health Monitor

A self-contained service observability lab modelling a **college print centre** (`thesis_draft`, `lab_manual`, `poster_a1`, `exam_packet`, `syllabus_handout`, `course_reader`) backed by a bounded Redis queue, independent queue-age exporter, Prometheus recording/alerting rules, `promtool` deterministic rule tests, and a provisioned Grafana dashboard.

All endpoints bind strictly to loopback (`127.0.0.1`). No external notification channels or paid tools are used.

## Architecture

```mermaid
flowchart LR
    P["Producer (seeded workload)"] -->|RPUSH print:queue| R[(Redis)]
    W["Worker (heartbeat + retries + DLQ)"] -->|LPOP / RPUSH retry / DLQ| R
    E["Queue Exporter (independent)"] -->|LLEN + LRANGE oldest age| R
    E -->|127.0.0.1:9101/metrics| Prom[Prometheus]
    W -->|127.0.0.1:9102/metrics| Prom
    P -->|127.0.0.1:9103/metrics| Prom
    Prom -->|PromQL + Alerts| Graf["Grafana (127.0.0.1:3000)"]
    Prom -->|/api/v1/alerts| CLI["Local Alert Inspector CLI"]
```

### Key Design Choices
1. **Independent Queue Exporter (`src/queue_monitor/exporter.py`)**: Reads Redis directly so `print_queue_depth` and `print_queue_oldest_age_seconds` remain observable even when the worker is stopped (`print_worker_up == 0`).
2. **Empty-Queue Convention**: When `print_queue_depth == 0`, `print_queue_oldest_age_seconds` is explicitly `0.0` (never `NaN` or `-1`) so PromQL alerts and Grafana panels stay deterministic.
3. **Retry Timestamp Retention (`PrintJob.with_retry`)**: Retried jobs keep their original `enqueued_at` timestamp, so end-to-end latency and oldest waiting age reflect true customer wait time.
4. **Histogram Buckets**: `(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 40.0, 80.0, 160.0)` seconds cover normal print jobs (`0.05s–0.5s`), slowed workers (`1s–5s`), and outage recovery (`10s–160s`).
5. **Zero-Traffic & Absent-Target Guards**: Recording rules use `or vector(0)` and `clamp_min(..., 1e-9)`, `JobFailureRatioHigh` requires `>= 5` terminal events in `30s`, and `WorkerMissingWithBacklog` explicitly checks `absent(up{job="print-worker"})`.

---

## Setup & One-Command Demo (Windows PowerShell)

Paths containing spaces are safe when quoted:

```powershell
cd "queue-monitor"
python -m venv ".venv"
& ".venv\Scripts\python.exe" -m pip install -r "requirements.txt"
```

Run the main local demo (lint/unit/drill with loopback `/metrics` servers, timeline JSON, and incident report):

```powershell
& ".venv\Scripts\python.exe" "scripts\run_demo.py" --profile short --local --serve-metrics --speed 15
```

### Reproduce Short & Extended Drills

```powershell
# Short profile (~45s simulated, accelerated with --speed 15)
& ".venv\Scripts\python.exe" -m queue_monitor.cli drill --profile short --seed 42 --local --speed 15

# Extended profile (~180s simulated, for longer Grafana curves)
& ".venv\Scripts\python.exe" -m queue_monitor.cli drill --profile extended --seed 42 --local --speed 10

# Single phase (steady | burst | slow | stopped | recovery)
& ".venv\Scripts\python.exe" -m queue_monitor.cli scenario burst --profile short --seed 42 --local
```

### Docker Compose Stack & `promtool` (on Docker-enabled hosts)

```powershell
docker compose config --quiet
docker run --rm --entrypoint /bin/promtool -v "${PWD}\prometheus:/etc/prometheus:ro" prom/prometheus:v2.55.1 test rules /etc/prometheus/tests/alerts_test.yml
docker compose up -d --build
```

Inspect firing alerts locally without external notification channels:

```powershell
& ".venv\Scripts\python.exe" -m queue_monitor.cli alerts --prometheus-url http://127.0.0.1:9090
```

Clean up only this project's containers/volumes:

```powershell
docker compose down --volumes --remove-orphans
```

---

## Worked Example (`short` Profile, `seed=42`, `age_threshold=8.0s`)

In our verified local run (`logs/incident-report.md`):
- **Steady (`8.0s`)**: 16 enqueued, 16 completed, end depth `0`, max oldest age `0.12s`.
- **Exam-Week Burst (`5.1s`)**: 30 enqueued, 29 completed, end depth `1`, max oldest age `0.24s` (no sustained age alert).
- **Slowed Worker (`11.0s`)**: 25 enqueued, 9 completed, 1 retried, end depth `17`, max oldest age `7.7s`.
- **Stopped Worker (`8.0s`)**: 16 enqueued, 0 completed, end depth `33`, max oldest age `15.7s` (`worker_up=False`).
- **Recovery (`14.0s`)**: 14 enqueued, 45 completed, 7 retried, 2 failed, end depth `0`, max oldest age `17.32s`.
- **Time to Detect (TTD)**: `24.6s` | **Time to Recover (TTR)**: `10.78s`.

---

## Known Limitations
- The `short` profile uses `5s` scrape intervals and `10s` `for:` durations for fast local verification; production deployments should use `15s–30s` scrapes and `2m–5m` `for:` durations (documented in `prometheus/rules/queue_alerts.yml`).
- On hosts without `docker` or `promtool`, `scripts/run_demo.py` runs the `fakeredis` simulation and skips container/promtool checks cleanly.
