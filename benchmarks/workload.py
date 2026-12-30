"""Deterministic asyncio workload generator for gateway and direct-worker runs."""
from __future__ import annotations

import argparse
import asyncio
import random
import time
import uuid
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

import httpx


@dataclass(frozen=True)
class WorkloadConfig:
    requests: int = 500
    rps: float = 50
    concurrency: int = 32
    repeated_prefix_ratio: float = 0.7
    burst_every_s: float = 0
    burst_multiplier: float = 3
    retry_ratio: float = 0.05
    seed: int = 7
    model: str = "simulated-llm"
    user_id: str = "bench-user"
    latitude: float = 37.7749
    longitude: float = -77.0365

    def validate(self) -> None:
        if self.requests < 1 or self.rps <= 0 or self.concurrency < 1:
            raise ValueError("requests, rps, and concurrency must be positive")
        if not 0 <= self.repeated_prefix_ratio <= 1 or not 0 <= self.retry_ratio <= 1:
            raise ValueError("prefix and retry ratios must be in [0, 1]")
        if self.burst_every_s < 0 or self.burst_multiplier < 1:
            raise ValueError("burst interval must be non-negative and multiplier at least one")


def request_schedule(config: WorkloadConfig) -> list[float]:
    """Return deterministic offsets, compressing selected windows to create bursts."""
    config.validate()
    offsets: list[float] = []
    normal_interval = 1 / config.rps
    elapsed = 0.0
    for index in range(config.requests):
        if index:
            interval = normal_interval
            if config.burst_every_s and int(elapsed / config.burst_every_s) % 2 == 1:
                interval /= config.burst_multiplier
            elapsed += interval
        offsets.append(elapsed)
    return offsets


async def generate(config: WorkloadConfig, send: Callable[[dict[str, Any], str], Awaitable[tuple[int, dict[str, Any], dict[str, str]]]], *, run_id: str | None = None) -> list[dict[str, Any]]:
    """Schedule a seeded stream and capture status, response, timing, and request ID."""
    config.validate()
    rng = random.Random(config.seed)
    run_id = run_id or f"bench-{uuid.uuid4().hex[:12]}"
    prefix_pool = [f"shared-prefix-{i}" for i in range(max(1, round(config.requests * (1 - config.repeated_prefix_ratio))))]
    initial_ids = [f"{run_id}-{i:07d}" for i in range(config.requests)]
    retry_flags = [rng.random() < config.retry_ratio for _ in initial_ids]
    bodies = []
    for index in range(config.requests):
        prefix = prefix_pool[rng.randrange(len(prefix_pool))] if rng.random() < config.repeated_prefix_ratio else f"unique-{run_id}-{index}"
        bodies.append({"model": config.model, "prompt": f"Benchmark prompt {index}: {prefix} explain the request.",
                       "user_id": config.user_id, "prefix_hash": prefix, "input_tokens": 24,
                       "output_tokens": 32, "latitude": config.latitude, "longitude": config.longitude})
    sem = asyncio.Semaphore(config.concurrency)
    started = time.perf_counter()
    rows: list[dict[str, Any]] = []
    rows_lock = asyncio.Lock()

    async def issue(index: int, offset: float, request_id: str) -> None:
        delay = started + offset - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
        body = bodies[index]
        async def send_once(is_retry: bool) -> None:
            async with sem:
                t0 = time.perf_counter()
                try:
                    status, payload, headers = await send(body, request_id)
                    row = {"request_id": request_id, "retry": is_retry, "status_code": status,
                           "latency_ms": (time.perf_counter() - t0) * 1000, "response": payload,
                           "headers": headers, "error": None}
                except Exception as exc:
                    row = {"request_id": request_id, "retry": is_retry, "status_code": 0,
                           "latency_ms": (time.perf_counter() - t0) * 1000, "response": {},
                           "headers": {}, "error": f"{type(exc).__name__}: {exc}"}
                async with rows_lock:
                    rows.append(row)

        await send_once(False)
        if retry_flags[index]:
            # Sequential retry makes the second call observe the cached result for this ID.
            await send_once(True)

    tasks = []
    offsets = request_schedule(config)
    for index, offset in enumerate(offsets):
        rid = initial_ids[index]
        tasks.append(asyncio.create_task(issue(index, offset, rid)))
    await asyncio.gather(*tasks)
    return sorted(rows, key=lambda row: (row["request_id"], row["retry"]))


async def _cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--rps", type=float, default=50)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--prefix-ratio", type=float, default=.7)
    parser.add_argument("--retry-ratio", type=float, default=.05)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    config = WorkloadConfig(args.requests, args.rps, args.concurrency, args.prefix_ratio, retry_ratio=args.retry_ratio, seed=args.seed)
    async with httpx.AsyncClient(timeout=60) as client:
        async def send(body, request_id):
            res = await client.post(args.url.rstrip("/") + "/v1/completions", json=body, headers={"X-Request-Id": request_id})
            try: payload = res.json()
            except ValueError: payload = {"text": res.text}
            return res.status_code, payload, dict(res.headers)
        rows = await generate(config, send)
        print(f"completed {len(rows)} attempts; successful={sum(200 <= r['status_code'] < 300 for r in rows)}")


if __name__ == "__main__":
    asyncio.run(_cli())
