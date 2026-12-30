# Resume bullets and system-design tradeoffs

## Resume bullet templates

Replace every bracket with a result from `benchmarks/results/latest_summary.json`. Keep the workload size, RPS, concurrency, and date available so the figures have context.

1. Built an async FastAPI inference gateway routing across **[N] regions** using geospatial, cost, queue-depth, and prefix-affinity signals; measured **[aggregator throughput] req/s** and **[aggregator p95] ms p95** at **[RPS] RPS / [concurrency] concurrent requests**.
2. Added Redis Lua regional token buckets, short-window batching, and bounded circuit-breaker failover; during a **[outage duration] s** worker outage measured **[error rate]% errors**, **[429 rate]% admission rejections**, and **[MTTR] ms MTTR** versus baseline **[baseline error rate]% errors**.
3. Implemented asynchronous PostgreSQL audit flushing and request-ID replay handling; at **[request count] requests**, recorded **[audit row count] audit rows**, **[duplicate request ID count] duplicate IDs**, and **[audit queue drop count] dropped writes**.

Avoid claiming a percentage improvement unless baseline and aggregator use matching workload arguments and the delta in `latest_summary.json` supports it. The baseline intentionally bypasses the gateway’s audit path, so compare audit integrity within aggregator runs rather than as a baseline improvement.

## Likely system-design follow-ups

### How would you prevent cache stampedes?

The current prefix affinity entry is a routing hint with a TTL, not a shared inference-result cache. If expensive result caching is added, use per-key single-flight so only one request recomputes a missing key, bounded lock leases with owner tokens, and stale-while-revalidate for safe responses. Add TTL jitter to avoid synchronized expiration. Never hold a Redis lock while waiting indefinitely on a worker.

### How would you reduce circuit-breaker flapping?

Use a rolling outcome/latency window with a minimum sample count, a minimum open duration, and a small number of half-open probes. Add jitter to recovery probes across gateway instances. Keep state per endpoint and classify client errors separately from upstream failures. Persist transitions for diagnosis, but treat transition history as observability rather than a distributed lock; a multi-replica gateway would need shared breaker state or a deliberately local-breaker policy.

### How would you limit retry storms?

Retry only transient upstream failures and only when the request carries an idempotency key. Bound retries to a single fallback hop, use the remaining request deadline, exponential backoff with full jitter for asynchronous/background retries, and honor `Retry-After` for admission responses. Apply retry budgets per region so a failing worker does not multiply load on every healthy worker.

### What happens when audit writes fall behind?

The current flusher has a bounded primary queue and bounded in-memory spill, exposes pending/spilled/dropped counts, retries failed inserts, and uses conflict-safe repository writes. This bounds memory but cannot guarantee persistence across process loss. For stronger delivery guarantees, move audit events to a durable broker or transactional outbox, alert before queue saturation, and define whether the API should shed load or synchronously reject requests when the audit system is unavailable. Do not silently describe in-memory spill as durable storage.
