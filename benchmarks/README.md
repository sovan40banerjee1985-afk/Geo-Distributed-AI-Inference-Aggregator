# Reproducible benchmark and chaos run

The harness runs the same seeded workload in two modes. `baseline` sends directly to the three mock workers using round-robin selection. `aggregator` sends through `POST /v1/completions`, exercising endpoint scoring, prefix affinity, batching windows, the Redis Lua admission bucket, circuit breakers, failover, and the async audit queue. Both modes inject an outage into the selected worker during the run and restore it afterward.

## Start the stack

Run these commands from the repository root with Docker Compose v2:

```sh
docker compose up -d --build postgres redis worker-us-east worker-eu-west worker-ap-south migrate gateway
docker compose ps
```

The gateway startup runs the idempotent endpoint seed after migrations. The host ports are gateway `8000`, workers `8101` (us-east), `8102` (eu-west), and `8103` (ap-south); PostgreSQL is `5432` and Redis is `6379`.

For repeatable cache and audit comparisons, use a fresh database/Redis state or unique benchmark run IDs are used automatically. The harness does not delete prior database rows. To reset the local compose database and Redis data, use `docker compose down -v` before bringing the stack up again.

## Run both modes

Install the repository requirements in the Python environment used to invoke the harness, then run:

```sh
make bench-baseline
make bench-aggregator
make bench-report
```

The benchmark writes `benchmarks/results/baseline.json`, `baseline.csv`, `aggregator.json`, and `aggregator.csv`. The report writes `benchmarks/results/latest_summary.json` and `latest_summary.md`. You can also invoke a run directly:

```sh
python -m benchmarks.run_ab aggregator --requests 1200 --rps 80 --concurrency 48 --prefix-ratio 0.7 --retry-ratio 0.05 --seed 21 --outage-after 8 --outage-duration 6
python -m benchmarks.report benchmarks/results/baseline.json benchmarks/results/aggregator.json
```

`baseline` and `aggregator` should use matching workload arguments. The seeded request schedule, prompt selection, prefix assignment, and retry decisions are deterministic for a given seed. Each injected retry follows its original response, reuses the same `X-Request-Id` and body, and should receive the cached response. The outage worker can be changed with `--outage-worker http://127.0.0.1:8102`.

## Configuration

| Variable / option | Default | Purpose |
|---|---:|---|
| `BENCH_REQUESTS` / `--requests` | `500` | Number of original requests; injected retries add attempts. |
| `BENCH_RPS` / `--rps` | `50` | Target average request start rate. |
| `BENCH_CONCURRENCY` / `--concurrency` | `32` | Maximum in-flight HTTP requests. |
| `BENCH_PREFIX_RATIO` / `--prefix-ratio` | `0.7` | Fraction assigned to a shared prefix pool. |
| `BENCH_RETRY_RATIO` / `--retry-ratio` | `0.05` | Fraction of IDs retried after first response. |
| `BENCH_SEED` / `--seed` | `7` | Random seed for prefix and retry choices. |
| `BENCH_BURST_EVERY_S` / `--burst-every` | `10` | Alternating schedule window size; `0` disables bursts. |
| `BENCH_BURST_MULTIPLIER` / `--burst-multiplier` | `3` | Request spacing compression in burst windows. |
| `GATEWAY_URL` / `--gateway-url` | `http://127.0.0.1:8000` | Gateway origin. |
| `OUTAGE_WORKER_URL` / `--outage-worker` | `http://127.0.0.1:8101` | Worker whose admin endpoint is toggled. |
| `OUTAGE_AFTER_S` / `--outage-after` | `5` | Seconds after run start before failure injection. |
| `OUTAGE_DURATION_S` / `--outage-duration` | `5` | Forced-down duration before recovery. |
| `DATABASE_URL` | local compose PostgreSQL URL | Used by report to verify audit row counts and duplicate IDs. |
| `RATE_LIMIT_CAPACITY` | `1000` in compose | Gateway token-bucket capacity. |
| `RATE_LIMIT_REFILL_PER_SECOND` | `1000` in compose | Gateway bucket refill rate. |
| `BREAKER_FAILURE_THRESHOLD` | `5` in compose | Consecutive/window failures before opening a worker circuit. |
| `MAX_BATCH_SIZE` / `FLUSH_TIMEOUT_MS` | `8` / `5` | Gateway micro-batcher size and flush window. |

Before exporting aggregator results, the runner waits up to 30 seconds for the gateway's audit queue depth to reach zero. The report queries audit rows whose `request_id` starts with that run's unique ID. `duplicate_request_ids: 0` confirms no duplicate persisted rows for the run. `null` means the database check was skipped or the CSV did not include a run ID. CSV and JSON outputs both carry request status, latency, response cost, and run identity.

## Resume bullet worksheet

Only use deltas present in `latest_summary.json` and retain the workload settings and date alongside the claim.

```text
Built a geo-distributed inference gateway that improved [throughput delta]% throughput and changed p95 latency by [p95 delta]% under [RPS] RPS / [concurrency] concurrency, with [error rate]% errors and [429 rate]% admission rejections during a [outage duration]s worker outage; verified [duplicate_request_ids] duplicate audit rows and [MTTR]ms recovery time.
```

Replace every bracketed value with a measured result. If the report contains `null` for audit validation or MTTR, omit that claim until a run captures the measurement.
