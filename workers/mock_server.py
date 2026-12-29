"""Configurable FastAPI mock inference worker for local routing tests."""

import asyncio
import os
import random
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


def _env_int(name: str, default: int) -> int:
    value = int(os.getenv(name, str(default)))
    if value < 0:
        raise ValueError(f"{name} must be non-negative")
    return value


def _env_float(name: str, default: float) -> float:
    value = float(os.getenv(name, str(default)))
    if value < 0:
        raise ValueError(f"{name} must be non-negative")
    return value


REGION_CODE = os.getenv("REGION_CODE", "us-east")
MODEL_ID = os.getenv("MODEL_ID", "simulated-llm")
BASE_LATENCY_MS = _env_int("BASE_LATENCY_MS", 100)
COLD_PREFIX_PENALTY_MS = _env_int("COLD_PREFIX_PENALTY_MS", 250)
INPUT_COST_PER_1K = _env_float("INPUT_COST_PER_1K", 0.0005)
OUTPUT_COST_PER_1K = _env_float("OUTPUT_COST_PER_1K", 0.0015)
MAX_CONCURRENCY = max(1, _env_int("MAX_CONCURRENCY", 8))
FAIL_RATE = min(1.0, _env_float("FAIL_RATE", 0.0))
FORCE_DOWN = os.getenv("FORCE_DOWN", "false").strip().lower() in {"1", "true", "yes", "on"}

_active_requests = 0
_state_lock = asyncio.Lock()
_seen_prefixes: set[str] = set()


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield


app = FastAPI(title=f"Mock inference worker ({REGION_CODE})", lifespan=lifespan)


class InferenceRequest(BaseModel):
    model: str | None = None
    prompt: str | list[Any] = ""
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int = Field(default=32, ge=0)
    prefix_hash: str | None = None


class AdminState(BaseModel):
    force_down: bool | None = None
    fail_rate: float | None = Field(default=None, ge=0, le=1)


@app.get("/health")
async def health() -> dict[str, Any]:
    if FORCE_DOWN:
        raise HTTPException(status_code=503, detail="worker is forced down")
    return {"status": "healthy", "region_code": REGION_CODE, "model_id": MODEL_ID}


@app.get("/v1/models")
async def models() -> dict[str, Any]:
    return {"data": [{"id": MODEL_ID, "object": "model", "region_code": REGION_CODE}]}


@app.put("/admin/state")
@app.patch("/admin/state")
async def update_state(state: AdminState) -> dict[str, Any]:
    global FORCE_DOWN, FAIL_RATE
    if state.force_down is not None:
        FORCE_DOWN = state.force_down
    if state.fail_rate is not None:
        FAIL_RATE = state.fail_rate
    return {"force_down": FORCE_DOWN, "fail_rate": FAIL_RATE}


@app.get("/admin/state")
async def get_state() -> dict[str, Any]:
    async with _state_lock:
        active = _active_requests
    return {
        "region_code": REGION_CODE,
        "model_id": MODEL_ID,
        "force_down": FORCE_DOWN,
        "fail_rate": FAIL_RATE,
        "active_requests": active,
        "max_concurrency": MAX_CONCURRENCY,
    }


@app.post("/v1/inference")
@app.post("/v1/chat/completions")
async def infer(request: InferenceRequest) -> dict[str, Any]:
    global _active_requests
    if request.model and request.model != MODEL_ID:
        raise HTTPException(status_code=404, detail=f"model {request.model!r} is not served here")

    async with _state_lock:
        if FORCE_DOWN:
            raise HTTPException(status_code=503, detail="worker is forced down")
        if _active_requests >= MAX_CONCURRENCY:
            raise HTTPException(status_code=429, detail="worker concurrency limit reached")
        _active_requests += 1

    started = time.perf_counter()
    try:
        if random.random() < FAIL_RATE:
            raise HTTPException(status_code=503, detail="simulated worker failure")
        prefix = request.prefix_hash
        if prefix is None and isinstance(request.prompt, str):
            prefix = request.prompt[:256] if request.prompt else None
        cold = bool(prefix) and prefix not in _seen_prefixes
        if prefix:
            _seen_prefixes.add(prefix)
        await asyncio.sleep((BASE_LATENCY_MS + (COLD_PREFIX_PENALTY_MS if cold else 0)) / 1000)

        input_tokens = request.input_tokens
        if input_tokens is None:
            input_tokens = max(1, len(request.prompt.split())) if isinstance(request.prompt, str) and request.prompt else 0
        input_cost = input_tokens * INPUT_COST_PER_1K / 1000
        output_cost = request.output_tokens * OUTPUT_COST_PER_1K / 1000
        elapsed_ms = round((time.perf_counter() - started) * 1000)
        return {
            "id": f"mock-{time.time_ns()}",
            "model": request.model or MODEL_ID,
            "region_code": REGION_CODE,
            "text": f"Mock response from {REGION_CODE} for {input_tokens} input tokens.",
            "usage": {"input_tokens": input_tokens, "output_tokens": request.output_tokens},
            "cost": {"input": input_cost, "output": output_cost, "total": input_cost + output_cost},
            "latency_ms": elapsed_ms,
            "cold_prefix": cold,
        }
    finally:
        async with _state_lock:
            _active_requests -= 1
