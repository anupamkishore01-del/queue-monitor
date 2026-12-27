# Queue Health Monitor — Alert Runbooks

These runbooks are linked directly from `prometheus/rules/queue_alerts.yml` via `runbook_url`.

---

## `QueueOldestJobAgeHigh` {#queue-oldest-job-age-high}

- **Alert Expression**: `print_queue_oldest_age_seconds > 8` (`for: 10s` in short test profile; `5m` in production)
- **Dashboard Panel**: `Oldest Waiting Job Age` (`viewPanel=3`)

### Diagnostic Steps
1. **Check Worker Health (`viewPanel=4`)**: Confirm whether `print_worker_up == 1` and `up{job="print-worker"} == 1`. If `0`, follow [`WorkerMissingWithBacklog`](#worker-missing-with-backlog) first.
2. **Compare Demand vs Processing Rate (`viewPanel=1`, `viewPanel=2`)**: Check if `job:print_jobs_enqueued:rate30s` exceeds `job:print_jobs_completed:rate30s` (e.g., exam-week burst) or if `print_job_processing_duration_seconds` p95 (`viewPanel=5`) spiked (slowed worker).
3. **Check Retries**: High `print_jobs_retried_total` rate with `enqueued_at` retention can keep a single retrying job's age climbing even as `print_queue_depth` falls.
4. **Inspect Queue Directly**:
   ```powershell
   docker compose exec redis redis-cli LLEN print:queue
   ```

### Verification Step
Confirm `print_queue_oldest_age_seconds` drops below `8s` on `viewPanel=3` and the alert clears in Prometheus (`python -m queue_monitor.cli alerts`).

---

## `WorkerMissingWithBacklog` {#worker-missing-with-backlog}

- **Alert Expression**: `(absent(up{job="print-worker"}) or up{job="print-worker"} == 0 or print_worker_up == 0) and (print_queue_depth > 0)` (`for: 10s` in short test profile; `2m` in production)
- **Dashboard Panel**: `Worker Health & Availability` (`viewPanel=4`)

### Diagnostic Steps
1. **Verify Independent Queue Visibility**: `queue-exporter` (`127.0.0.1:9101/metrics`) remains up while the worker is down, so `print_queue_depth` and `print_queue_oldest_age_seconds` are still accurate.
2. **Check Worker Container / Process**:
   ```powershell
   docker compose ps worker
   docker compose logs --tail 50 worker
   ```
3. **Restart Worker**:
   ```powershell
   docker compose up -d worker
   ```

### Verification Step
Confirm `up{job="print-worker"} == 1` and `print_worker_up == 1` on `viewPanel=4`, `print_queue_depth` drains toward `0` on `viewPanel=1`, and `WorkerMissingWithBacklog` disappears from `python -m queue_monitor.cli alerts`.

---

## `JobFailureRatioHigh` {#job-failure-ratio-high}

- **Alert Expression**: `(job:print_job_failure_ratio:rate30s > 0.20) and (job:print_jobs_terminal_volume:increase30s >= 5)` (`for: 10s` in short test profile; `5m` in production)
- **Dashboard Panel**: `Errors & Failure Ratio` (`viewPanel=6`)

### Diagnostic Steps
1. **Inspect Failure Reasons**: Query `sum by (reason, job_type) (increase(print_jobs_failed_total[5m]))` in Prometheus (`http://127.0.0.1:9090/graph`) to distinguish `corrupt_pdf` from `retries_exhausted`.
2. **Inspect Dead-Letter List (`print:dlq`)**:
   ```powershell
   docker compose exec redis redis-cli LRANGE print:dlq 0 5
   ```
3. **Check Worker Logs** for recurring parsing or downstream printer errors.

### Verification Step
Confirm `job:print_job_failure_ratio:rate30s` falls below `0.20` on `viewPanel=6` and `JobFailureRatioHigh` clears in `python -m queue_monitor.cli alerts`.
