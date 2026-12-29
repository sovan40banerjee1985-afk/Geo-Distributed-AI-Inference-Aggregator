# Database design

PostgreSQL is the durable source for endpoint/model-region configuration, inference FinOps audit records, and endpoint health/circuit transitions. `inference_audit_logs` is range partitioned by `created_at`; the `(request_id, created_at)` unique key supports idempotent writes while respecting PostgreSQL's requirement that partitioned unique keys contain the partition key. A default partition accepts dates before/after explicitly provisioned monthly partitions. Provision future monthly partitions ahead of expected traffic for predictable operations.

Live queue depth, admission token buckets, and prefix-cache routing (`prefix_hash -> worker_id` with TTL) belong in Redis. Do not persist queue depth or KV tensors in SQL. Health history is append-only and supports outage duration/MTTR analysis. Audit rows should be treated as append-only by application policy.

Set `DATABASE_URL` to an async SQLAlchemy URL such as `postgresql+asyncpg://...`. Run migrations with `alembic upgrade head`, then seed simulated region endpoints with `python -m app.db.seed`. The seed script is safe to rerun.
