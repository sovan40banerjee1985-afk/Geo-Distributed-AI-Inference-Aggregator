"""Summarize exported benchmark runs and verify persisted request ID uniqueness."""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"


def percentile(values: list[float], quantile: float) -> float | None:
    if not values: return None
    ordered = sorted(values)
    index = (len(ordered) - 1) * quantile
    lo, hi = int(index), min(int(index) + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (index - lo), 3)


def read_run(path: Path) -> dict[str, Any]:
    if path.suffix.lower() == ".json":
        return json.loads(path.read_text(encoding="utf-8"))
    if path.suffix.lower() == ".csv":
        rows = []
        run_id, duration = "unknown", 0
        with path.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                run_id, duration = row.get("run_id", run_id), float(row.get("duration_s", duration) or duration)
                for col in ("retry",): row[col] = row[col].lower() == "true"
                row["status_code"] = int(row["status_code"])
                row["latency_ms"] = float(row["latency_ms"])
                for col in ("response", "headers"): row[col] = json.loads(row[col] or "{}")
                rows.append(row)
        mode = path.stem
        return {"run_id": run_id, "mode": mode, "duration_s": duration, "rows": rows,
                "attempt_count": len(rows), "outage": {}}
    raise ValueError(f"unsupported run format: {path}")


async def audit_counts(run_id: str, database_url: str | None) -> dict[str, int | bool | None]:
    if not database_url or run_id == "unknown":
        return {"audit_rows": None, "duplicate_request_ids": None, "idempotency_ok": None}
    try:
        import asyncpg
    except ImportError as exc:
        raise RuntimeError("asyncpg is required for database audit verification") from exc
    url = database_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(url)
    try:
        pattern = run_id + "-%"
        audit_rows = await conn.fetchval("SELECT count(*) FROM inference_audit_logs WHERE request_id LIKE $1", pattern)
        duplicate_ids = await conn.fetchval(
            "SELECT count(*) FROM (SELECT request_id FROM inference_audit_logs WHERE request_id LIKE $1 "
            "GROUP BY request_id HAVING count(*) > 1) AS duplicate_ids", pattern)
        return {"audit_rows": int(audit_rows), "duplicate_request_ids": int(duplicate_ids),
                "idempotency_ok": int(duplicate_ids) == 0}
    finally:
        await conn.close()


async def summarize(run: dict[str, Any], database_url: str | None) -> dict[str, Any]:
    rows = run.get("rows", [])
    logical_rows = [row for row in rows if not row.get("retry", False)]
    success = [row for row in logical_rows if 200 <= int(row.get("status_code", 0)) < 300]
    status_codes = [int(row.get("status_code", 0)) for row in rows]
    latencies = [float(row.get("latency_ms", 0)) for row in success]
    logical_codes = [int(row.get("status_code", 0)) for row in logical_rows]
    errors = sum(code == 0 or code >= 500 or 400 <= code < 500 and code != 429 for code in logical_codes)
    rejected = sum(code == 429 for code in logical_codes)
    cost = sum(float(((row.get("response") or {}).get("cost") or {}).get("total", 0) or 0) for row in success)
    duration = float(run.get("duration_s", 0))
    audit = await audit_counts(run.get("run_id", "unknown"), database_url)
    outage = run.get("outage", {})
    gateway_metrics = outage.get("gateway_metrics", {})
    return {"run_id": run.get("run_id"), "mode": run.get("mode"), "duration_s": round(duration, 3),
            "attempts": len(rows), "successful_requests": len(success),
            "throughput_rps": round(len(success) / duration, 3) if duration > 0 else None,
            "p50_latency_ms": percentile(latencies, .50), "p95_latency_ms": percentile(latencies, .95),
            "p99_latency_ms": percentile(latencies, .99), "error_count": errors,
            "error_rate": round(errors / len(logical_rows), 6) if logical_rows else 0,
            "rejected_429_count": rejected, "rate_429": round(rejected / len(logical_rows), 6) if logical_rows else 0,
            "total_cost": round(cost, 9), "cost_per_1k_successful_requests": round(cost * 1000 / len(success), 9) if success else None,
            "mttr_ms": outage.get("mttr_ms"), "audit_rows": audit["audit_rows"],
            "audit_flush_completed": outage.get("audit_flush_completed"),
            "audit_drop_count": gateway_metrics.get("gateway_audit_dropped_total"),
            "audit_spill_count": gateway_metrics.get("gateway_audit_spilled_total"),
            "duplicate_request_ids": audit["duplicate_request_ids"], "idempotency_ok": audit["idempotency_ok"]}


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="*", type=Path, help="run JSON or CSV; defaults to results/baseline.json and aggregator.json")
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/inference_aggregator"))
    args = parser.parse_args()
    paths = args.runs or [RESULTS / "baseline.json", RESULTS / "aggregator.json"]
    summaries = [await summarize(read_run(path), args.database_url) for path in paths]
    summary: dict[str, Any] = {"schema_version": 1, "runs": summaries}
    by_mode = {item["mode"]: item for item in summaries}
    if "baseline" in by_mode and "aggregator" in by_mode:
        base, agg = by_mode["baseline"], by_mode["aggregator"]
        summary["delta"] = {
            "throughput_rps_pct": _pct_delta(base.get("throughput_rps"), agg.get("throughput_rps")),
            "p95_latency_ms_pct": _pct_delta(base.get("p95_latency_ms"), agg.get("p95_latency_ms")),
            "cost_per_1k_pct": _pct_delta(base.get("cost_per_1k_successful_requests"), agg.get("cost_per_1k_successful_requests")),
            "error_rate_abs": round((agg.get("error_rate") or 0) - (base.get("error_rate") or 0), 6),
            "rate_429_abs": round((agg.get("rate_429") or 0) - (base.get("rate_429") or 0), 6),
        }
    RESULTS.mkdir(parents=True, exist_ok=True)
    json_path, md_path = RESULTS / "latest_summary.json", RESULTS / "latest_summary.md"
    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    md_path.write_text(to_markdown(summary), encoding="utf-8")
    print(f"Wrote {json_path} and {md_path}")


def _pct_delta(before: float | None, after: float | None) -> float | None:
    if before is None or after is None or before == 0: return None
    return round((after - before) / before * 100, 3)


def to_markdown(summary: dict[str, Any]) -> str:
    lines = ["# Benchmark summary", "", "| Mode | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors | 429 rate | MTTR (ms) | Cost / 1k | Audit duplicates | Audit drops |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for run in summary["runs"]:
        lines.append(f"| {run.get('mode')} | {run.get('throughput_rps')} | {run.get('p50_latency_ms')} | {run.get('p95_latency_ms')} | {run.get('p99_latency_ms')} | {run.get('error_rate')} | {run.get('rate_429')} | {run.get('mttr_ms')} | {run.get('cost_per_1k_successful_requests')} | {run.get('duplicate_request_ids')} | {run.get('audit_drop_count')} |")
    if "delta" in summary:
        lines.extend(["", "## Aggregator delta versus baseline", "", "| Metric | Change |", "|---|---:|"])
        for key, value in summary["delta"].items(): lines.append(f"| {key} | {value} |")
    lines.extend(["", "Idempotency passes when `duplicate_request_ids` is zero. A value of `null` means database verification was skipped.", ""])
    return "\n".join(lines)


if __name__ == "__main__":
    asyncio.run(main())
