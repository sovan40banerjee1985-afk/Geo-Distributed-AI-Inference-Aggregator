"""Run baseline or aggregator load with a mid-run worker outage and recovery."""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from benchmarks.workload import WorkloadConfig, generate

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
WORKERS = [os.getenv("WORKER_US_EAST_URL", "http://127.0.0.1:8101"),
           os.getenv("WORKER_EU_WEST_URL", "http://127.0.0.1:8102"),
           os.getenv("WORKER_AP_SOUTH_URL", "http://127.0.0.1:8103")]


def _cost(payload: dict[str, Any]) -> float:
    return float((payload.get("cost") or {}).get("total", 0) or 0)


async def run(mode: str, config: WorkloadConfig, *, gateway_url: str, outage_worker: str,
              outage_after_s: float, outage_duration_s: float) -> Path:
    if mode not in {"baseline", "aggregator"}:
        raise ValueError("mode must be baseline or aggregator")
    RESULTS.mkdir(parents=True, exist_ok=True)
    run_id = f"bench-{mode}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    started_at = datetime.now(timezone.utc).isoformat()
    run_started = time.perf_counter()
    events: dict[str, Any] = {"worker_url": outage_worker}
    async with httpx.AsyncClient(timeout=60) as client:
        outage_task: asyncio.Task | None = None

        async def inject_outage() -> None:
            await asyncio.sleep(outage_after_s)
            events["outage_started_at"] = datetime.now(timezone.utc).isoformat()
            events["outage_started_monotonic"] = time.perf_counter()
            down = await client.put(outage_worker.rstrip("/") + "/admin/state", json={"force_down": True})
            down.raise_for_status()
            await asyncio.sleep(outage_duration_s)
            events["recovery_requested_at"] = datetime.now(timezone.utc).isoformat()
            events["recovery_requested_monotonic"] = time.perf_counter()
            up = await client.put(outage_worker.rstrip("/") + "/admin/state", json={"force_down": False})
            up.raise_for_status()
            # MTTR is the elapsed injected unavailability plus detection on the health probe.
            while True:
                try:
                    probe = await client.get(outage_worker.rstrip("/") + "/health", timeout=2)
                    if probe.status_code == 200: break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(.05)
            events["recovered_at"] = datetime.now(timezone.utc).isoformat()
            events["recovered_monotonic"] = time.perf_counter()
            events["mttr_ms"] = max(0, round((events["recovered_monotonic"] - events["outage_started_monotonic"]) * 1000, 3))

        outage_task = asyncio.create_task(inject_outage())
        round_robin = 0

        async def send(body: dict[str, Any], request_id: str):
            nonlocal round_robin
            headers = {"X-Request-Id": request_id}
            if mode == "aggregator":
                response = await client.post(gateway_url.rstrip("/") + "/v1/completions", json=body, headers=headers)
            else:
                target = WORKERS[round_robin % len(WORKERS)]
                round_robin += 1
                response = await client.post(target.rstrip("/") + "/v1/inference", json=body, headers=headers)
            try: payload = response.json()
            except ValueError: payload = {"text": response.text}
            return response.status_code, payload, dict(response.headers)

        try:
            rows = await generate(config, send, run_id=run_id)
            if mode == "aggregator":
                events["audit_flush_completed"] = await wait_for_audit_flush(client, gateway_url)
                events["gateway_metrics"] = await read_gateway_metrics(client, gateway_url)
        finally:
            if outage_task and not outage_task.done():
                outage_task.cancel()
                await asyncio.gather(outage_task, return_exceptions=True)
                # Do not leave the worker forced down when a short run ends early.
                try: await client.put(outage_worker.rstrip("/") + "/admin/state", json={"force_down": False})
                except httpx.HTTPError: pass
        duration = time.perf_counter() - run_started
    result = {"schema_version": 1, "run_id": run_id, "mode": mode, "started_at": started_at,
              "duration_s": duration, "config": config.__dict__, "outage": events, "rows": rows,
              "attempt_count": len(rows), "success_count": sum(200 <= row["status_code"] < 300 for row in rows),
              "error_count": sum(row["status_code"] >= 400 or row["status_code"] == 0 for row in rows),
              "rejected_429_count": sum(row["status_code"] == 429 for row in rows),
              "total_cost": sum(_cost(row["response"]) for row in rows)}
    json_path = RESULTS / f"{mode}.json"
    json_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    csv_path = RESULTS / f"{mode}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as file:
        columns = ["run_id", "duration_s", "request_id", "retry", "status_code", "latency_ms", "error", "response", "headers"]
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({**row, "run_id": run_id, "duration_s": duration,
                             "response": json.dumps(row["response"]), "headers": json.dumps(row["headers"])})
    print(f"{mode}: {result['success_count']}/{len(rows)} successful in {duration:.2f}s; wrote {json_path} and {csv_path}")
    return json_path


async def wait_for_audit_flush(client: httpx.AsyncClient, gateway_url: str, timeout_s: float = 30) -> bool:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        try:
            response = await client.get(gateway_url.rstrip("/") + "/metrics", timeout=2)
            response.raise_for_status()
            for line in response.text.splitlines():
                if line.startswith("gateway_audit_queue_depth ") and int(float(line.rsplit(" ", 1)[1])) == 0:
                    return True
        except (httpx.HTTPError, ValueError):
            pass
        await asyncio.sleep(.1)
    return False


async def read_gateway_metrics(client: httpx.AsyncClient, gateway_url: str) -> dict[str, float]:
    response = await client.get(gateway_url.rstrip("/") + "/metrics", timeout=2)
    response.raise_for_status()
    values: dict[str, float] = {}
    for line in response.text.splitlines():
        if not line or line.startswith("#"):
            continue
        name, _, raw = line.partition(" ")
        try:
            values[name] = float(raw)
        except ValueError:
            continue
    return values


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["baseline", "aggregator"])
    parser.add_argument("--requests", type=int, default=int(os.getenv("BENCH_REQUESTS", "500")))
    parser.add_argument("--rps", type=float, default=float(os.getenv("BENCH_RPS", "50")))
    parser.add_argument("--concurrency", type=int, default=int(os.getenv("BENCH_CONCURRENCY", "32")))
    parser.add_argument("--prefix-ratio", type=float, default=float(os.getenv("BENCH_PREFIX_RATIO", ".7")))
    parser.add_argument("--retry-ratio", type=float, default=float(os.getenv("BENCH_RETRY_RATIO", ".05")))
    parser.add_argument("--burst-every", type=float, default=float(os.getenv("BENCH_BURST_EVERY_S", "10")))
    parser.add_argument("--burst-multiplier", type=float, default=float(os.getenv("BENCH_BURST_MULTIPLIER", "3")))
    parser.add_argument("--seed", type=int, default=int(os.getenv("BENCH_SEED", "7")))
    parser.add_argument("--gateway-url", default=os.getenv("GATEWAY_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--outage-worker", default=os.getenv("OUTAGE_WORKER_URL", WORKERS[0]))
    parser.add_argument("--outage-after", type=float, default=float(os.getenv("OUTAGE_AFTER_S", "5")))
    parser.add_argument("--outage-duration", type=float, default=float(os.getenv("OUTAGE_DURATION_S", "5")))
    args = parser.parse_args()
    config = WorkloadConfig(requests=args.requests, rps=args.rps, concurrency=args.concurrency,
                            repeated_prefix_ratio=args.prefix_ratio, burst_every_s=args.burst_every,
                            burst_multiplier=args.burst_multiplier, retry_ratio=args.retry_ratio, seed=args.seed)
    await run(args.mode, config, gateway_url=args.gateway_url, outage_worker=args.outage_worker,
              outage_after_s=args.outage_after, outage_duration_s=args.outage_duration)


if __name__ == "__main__":
    asyncio.run(main())
