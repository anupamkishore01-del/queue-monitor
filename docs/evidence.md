# Queue Health Monitor — Verification Evidence

This file records the input, command, expected behaviour, observed result, and output files for each main claim, including the **DevOps Intern** interview demonstration.

---

## 1. Unit, Replay, and Configuration Tests

- **Input**: `tests/test_queue_and_worker.py` and `tests/test_simulator_and_config.py`
- **Command** (PowerShell, from `queue-monitor`):
  ```powershell
  & ".venv\Scripts\pytest.exe" -v
  ```
- **Expected Behaviour**: All 10 tests pass, verifying:
  - Empty queue oldest-age convention (`0.0s`)
  - Bounded queue rejection at `MAX_QUEUE_SIZE`
  - `enqueued_at` retention across retries
  - Dead-letter queue (`print:dlq`) routing for permanent failures
  - Independent `queue-exporter` visibility while `print_worker_up == 0`
  - Queue depth falling while oldest job age climbs
  - Deterministic `seed=42` drill reproducibility and recovery
  - Loopback-only (`127.0.0.1`) port bindings in `docker-compose.yml`
  - Prometheus rule annotations (`dashboard_panel`, `runbook_url`) and Grafana 6-panel JSON structure
- **Observed Result**: `10 passed` (exit code `0`).
- **Output Files**: `tests/test_queue_and_worker.py`, `tests/test_simulator_and_config.py`

---

## 2. Lint and Formatting Checks

- **Input**: `src/`, `tests/`, `scripts/`
- **Command**:
  ```powershell
  & ".venv\Scripts\ruff.exe" check src tests scripts; & ".venv\Scripts\ruff.exe" format --check src tests scripts
  ```
- **Expected Behaviour**: Zero lint errors and all 13 Python files formatted.
- **Observed Result**: `All checks passed!`, `13 files already formatted`.
- **Output Files**: `pyproject.toml`

---

## 3. End-to-End Seeded Drill (`short` Profile, `seed=42`)

- **Input**: `short` profile (`steady` 8s, `burst` 5s, `slow` 10s, `stopped` 8s, `recovery` 14s), `seed=42`, `max_queue_size=200`, `age_threshold=8.0s`, in-process `fakeredis` with loopback `/metrics` servers (`127.0.0.1:9101-9103`).
- **Command**:
  ```powershell
  & ".venv\Scripts\python.exe" scripts\run_demo.py --profile short --local --serve-metrics --speed 15
  ```
- **Expected Behaviour**:
  - `steady` and `burst` drain cleanly (`max_oldest_age < 8.0s`).
  - `slow` builds backlog (`end_depth=17`, `max_oldest_age=7.7s`).
  - `stopped` halts worker (`worker_up=False`), queue grows to `33` jobs and `oldest_age` breaches `8.0s` (reaching `15.7s`).
  - `recovery` drains queue back to `0` jobs and `oldest_age` returns to `0.0s`.
  - Loopback `/metrics` endpoints on `127.0.0.1:9101`, `9102`, `9103` respond HTTP `200`.
- **Observed Result**:
  - `TTD = 24.6s`, `TTR = 10.78s`, `Peak Oldest Waiting Age = 17.32s`, `Peak End-of-Phase Queue Depth = 33`.
  - `steady`: 16 enqueued, 16 completed, end depth `0`, max age `0.12s`.
  - `burst`: 30 enqueued, 29 completed, end depth `1`, max age `0.24s`.
  - `slow`: 25 enqueued, 9 completed, 1 retried, end depth `17`, max age `7.7s`.
  - `stopped`: 16 enqueued, 0 completed, end depth `33`, max age `15.7s` (`worker_up=False`).
  - `recovery`: 14 enqueued, 45 completed, 7 retried, 2 failed, end depth `0`, max age `17.32s`.
- **Output Files**: `logs/timeline.json`, `logs/incident-report.md`

---

## 4. DevOps Intern Demonstration — Reproduce an Aged Queue, Trace Alert to Graph, and Show Recovery

1. **Reproduce an aged queue**:
   - Run the seeded drill (`scripts\run_demo.py --profile short --local --serve-metrics --speed 15`) or run the full Docker Compose stack (`docker compose up -d --build`) and execute `python -m queue_monitor.cli drill --profile short --seed 42`.
   - During `slow` (1.1s/job) and `stopped` (`worker_up=False`), `print_queue_oldest_age_seconds` climbs from `0.12s` (`steady`) to `7.7s` (`slow`), then breaches the `8.0s` threshold (`15.7s` in `stopped`, peaking at `17.32s` at the start of `recovery`).
2. **Trace the alert back to a graph & runbook**:
   - `QueueOldestJobAgeHigh` (`prometheus/rules/queue_alerts.yml`) triggers when `print_queue_oldest_age_seconds > 8` for `10s`.
   - Inspect firing alerts locally via `python -m queue_monitor.cli alerts` or `http://127.0.0.1:9090/alerts`.
   - Each alert annotation includes `dashboard_panel: http://127.0.0.1:3000/d/queue-health-monitor?viewPanel=3` (**Oldest Waiting Job Age**) and `runbook_url: docs/runbooks.md#queue-oldest-job-age-high`.
   - Comparing `viewPanel=3` (age), `viewPanel=4` (`print_worker_up == 0`), and `viewPanel=1`/`viewPanel=2` (enqueue vs completion rate) isolates whether the lag is caused by a stopped worker or slow processing.
3. **Show when it clears**:
   - In `recovery` (`worker_up=True`, `0.08s/job`), 45 jobs complete and queue depth drains from `33` to `0`.
   - `print_queue_oldest_age_seconds` drops back below `8.0s` (`TTR = 10.78s` from initial breach) and resets to `0.0s` on empty queue, clearing `QueueOldestJobAgeHigh` and `WorkerMissingWithBacklog`.

---

## 5. Environment Limitations & Unrun External Checks

- **Host environment**: Neither `docker` nor `promtool` is installed on this Windows host.
- **What ran**: Full Python unit/config test suite (`pytest -v`), `ruff` lint/format checks, and the simulated end-to-end drill (`scripts/run_demo.py --profile short --local --serve-metrics --speed 15`) using `fakeredis` and real loopback HTTP `/metrics` servers.
- **What could not run on this host**:
  - `docker compose config --quiet` and `docker compose up -d --build` (live Redis + Prometheus + Grafana containers)
  - `promtool test rules prometheus/tests/alerts_test.yml` (native Prometheus rule evaluator)
- **Exact commands to run on a Docker-enabled host**:
  ```powershell
  docker compose config --quiet
  docker run --rm --entrypoint /bin/promtool -v "${PWD}\prometheus:/etc/prometheus:ro" prom/prometheus:v2.55.1 test rules /etc/prometheus/tests/alerts_test.yml
  docker compose up -d --build
  ```
