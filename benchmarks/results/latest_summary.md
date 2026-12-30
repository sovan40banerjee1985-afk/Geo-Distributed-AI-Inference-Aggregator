# Benchmark summary

No measured run has been checked into this repository yet. Run `make bench-baseline`, `make bench-aggregator`, and `make bench-report` against the documented stack to replace this template with measured values.

| Mode | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors | 429 rate | MTTR (ms) | Cost / 1k | Audit duplicates | Audit drops |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | pending | pending | pending | pending | pending | pending | pending | pending | pending | pending |
| aggregator | pending | pending | pending | pending | pending | pending | pending | pending | pending | pending |

Idempotency passes when `duplicate_request_ids` is zero. A value of `null` means database verification was skipped.
