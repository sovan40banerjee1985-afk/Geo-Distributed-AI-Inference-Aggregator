# Geo-Distributed AI Inference Aggregator

Async FastAPI gateway for routing inference requests across regional workers. The gateway scores healthy endpoints by geography, price, Redis queue depth, and prefix affinity; applies regional admission limits; batches requests over short collection windows; fails over around unhealthy workers; and writes audit records asynchronously.

## Architecture

```mermaid
flowchart LR
    Client[Client<br/>X-Request-Id] --> Gateway[FastAPI gateway]
    Gateway --> Admission[Regional Lua token bucket<br/>Redis]
    Gateway --> Router[Health + circuit filter<br/>Haversine, price, queue, prefix]
    Router <--> Redis[(Redis<br/>prefix affinity TTL + queue depth)]
    Router --> Batch[Async micro-batcher<br/>model + region]
    Batch --> Workers[Regional inference workers]
    Workers -->|failure| Breaker[Circuit breaker<br/>one-hop fallback]
    Breaker --> Workers
    Gateway --> AuditQ[Bounded async audit queue]
    AuditQ --> DB[(PostgreSQL<br/>endpoints, health events, audit logs)]
```

## Quickstart

Requirements: Docker Compose v2, Python 3.12+, and GNU Make for the `make` shortcuts.

```sh
python -m venv .venv
# Linux/macOS
. .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
cp .env.example .env # PowerShell: Copy-Item .env.example .env
docker compose up -d --build postgres redis worker-us-east worker-eu-west worker-ap-south migrate gateway
docker compose ps
```

The gateway is at `http://127.0.0.1:8000`; mock workers are at ports 8101–8103. A quick completion request:

```sh
curl -X POST http://127.0.0.1:8000/v1/completions \
  -H 'Content-Type: application/json' -H 'X-Request-Id: quickstart-001' \
  -d '{"model":"simulated-llm","prompt":"A short test prompt","user_id":"demo","latitude":37.7749,"longitude":-77.0365}'
```

Run the benchmark pair and produce a summary:

```sh
make bench-baseline
make bench-aggregator
make bench-report
```

Run the test suite locally with `pytest -q`. CI also applies Alembic migrations and runs a short artifact-producing benchmark.

## Redis and PostgreSQL boundaries

| Redis: fast, ephemeral coordination | PostgreSQL: durable control and audit data |
|---|---|
| `prefix_hash -> endpoint_id` affinity with a configurable TTL (default 300 seconds). | Endpoint registry, current health/circuit state, and endpoint transition history. |
| Approximate live worker queue-depth counters with expiry. | Inference audit rows with usage, cost, latency, and status. |
| Atomic Lua token buckets keyed by regional endpoint and user, so one region’s admission traffic does not consume another region’s bucket. | `record_audit_log()` uses conflict-safe inserts for a repeated `(request_id, created_at)` write; the gateway also caches a successful response by request ID for replay. |

Redis state can expire or be rebuilt and is not the audit source of truth. PostgreSQL writes run behind a bounded in-process audit queue; queue depth, spill, drop, failed-write, retry, and dead-letter counters are exposed through `/metrics`. `app.db.repos.list_audit_logs()` provides bounded filtering by request ID, user, status, and timestamp range without exposing an unauthenticated audit endpoint. For strict audit durability across process loss, the in-process queue would need a durable broker or transactional outbox.

## Settings and request logs

`app/core/config.py` owns validated Pydantic Settings for database/Redis/worker URLs, HTTP timeouts and connection limits, batch size/window, token bucket limits, TTLs, audit queue bounds, and circuit thresholds. Environment variables override defaults; `.env.example` lists the supported local values. `app/core/logging.py` emits allowlisted JSON fields with request and trace context. Application events log prefix hashes and token counts, never prompt bodies; unstructured third-party log messages are redacted. The request ID comes from `X-Request-Id`, `Idempotency-Key`, or a generated UUID, and the gateway returns it in `X-Request-Id` on responses.

The example worker URLs use Compose service DNS names. When running the gateway directly on the host, set `WORKER_US_EAST_URL`, `WORKER_EU_WEST_URL`, and `WORKER_AP_SOUTH_URL` to the host ports shown above.

## Measured Results

No measured values are checked in yet. The table below is the current template from [`benchmarks/results/latest_summary.md`](benchmarks/results/latest_summary.md); `make bench-report` replaces it after both modes have run. Keep benchmark settings and environment alongside any published comparison.

| Mode | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors | 429 rate | MTTR (ms) | Cost / 1k | Audit duplicates | Audit drops |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | pending | pending | pending | pending | pending | pending | pending | pending | pending | pending |
| aggregator | pending | pending | pending | pending | pending | pending | pending | pending | pending | pending |

The report writes JSON and Markdown summaries in `benchmarks/results/`. Audit duplicate counts are scoped to each run ID and should be zero for an idempotent aggregator run.

Resume bullet templates and concise system-design follow-ups are in [`docs/resume-and-tradeoffs.md`](docs/resume-and-tradeoffs.md).
