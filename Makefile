.PHONY: bench-baseline bench-aggregator bench-report

BENCH_REQUESTS ?= 500
BENCH_RPS ?= 50
BENCH_CONCURRENCY ?= 32
BENCH_PREFIX_RATIO ?= 0.7
BENCH_RETRY_RATIO ?= 0.05
BENCH_SEED ?= 7

bench-baseline:
	python -m benchmarks.run_ab baseline --requests $(BENCH_REQUESTS) --rps $(BENCH_RPS) --concurrency $(BENCH_CONCURRENCY) --prefix-ratio $(BENCH_PREFIX_RATIO) --retry-ratio $(BENCH_RETRY_RATIO) --seed $(BENCH_SEED)

bench-aggregator:
	python -m benchmarks.run_ab aggregator --requests $(BENCH_REQUESTS) --rps $(BENCH_RPS) --concurrency $(BENCH_CONCURRENCY) --prefix-ratio $(BENCH_PREFIX_RATIO) --retry-ratio $(BENCH_RETRY_RATIO) --seed $(BENCH_SEED)

bench-report:
	python -m benchmarks.report
