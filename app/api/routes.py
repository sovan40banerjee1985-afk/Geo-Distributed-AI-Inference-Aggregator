"""Inference completion API, admission control, and Prometheus metrics."""
from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Endpoint
from app.db.schemas import AuditLogWrite, EndpointHealthEventWrite
from app.db.session import get_session, SessionLocal
from app.db.repos import record_health_event
from app.redis.limiter import RedisTokenBucket, create_redis_client
from app.redis.prefix_cache import PrefixCache
from app.routing.router import EndpointRouter
from app.batching.micro_batcher import MicroBatcher
from app.resilience.circuit_breaker import CircuitBreaker
from app.audit.flusher import AuditFlusher

router = APIRouter()
_redis = create_redis_client()
_limiter = RedisTokenBucket(_redis, int(os.getenv("RATE_LIMIT_CAPACITY", "60")), float(os.getenv("RATE_LIMIT_REFILL_PER_SECOND", "1")))
_cache = PrefixCache(_redis)
_endpoint_router = EndpointRouter(_cache)
_batcher = MicroBatcher(int(os.getenv("MAX_BATCH_SIZE", "8")), int(os.getenv("FLUSH_TIMEOUT_MS", "5")))
_breakers: dict[str, CircuitBreaker] = {}
_audit = AuditFlusher(SessionLocal)
_http: httpx.AsyncClient | None = None
_metrics = {"requests_total": 0, "rejected_total": 0, "fallback_total": 0, "errors_total": 0}


class CompletionRequest(BaseModel):
    model: str = Field(min_length=1, max_length=255)
    prompt: str | list[Any]
    user_id: str = "anonymous"
    region_code: str | None = None
    latitude: float = Field(default=0, ge=-90, le=90)
    longitude: float = Field(default=0, ge=-180, le=180)
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int = Field(default=32, ge=0)
    prefix_hash: str | None = None

    def get_prefix_hash(self) -> str | None:
        if self.prefix_hash: return self.prefix_hash
        if isinstance(self.prompt, str) and self.prompt:
            return hashlib.sha256(self.prompt[:256].encode()).hexdigest()
        return None


def configure_gateway(*, redis=None, http_client=None, batcher=None, router_impl=None, audit_flusher=None) -> None:
    """Dependency injection hook for applications and tests."""
    global _redis, _limiter, _cache, _endpoint_router, _batcher, _http, _audit
    if redis is not None:
        _redis = redis
        _limiter = RedisTokenBucket(redis, int(os.getenv("RATE_LIMIT_CAPACITY", "60")), float(os.getenv("RATE_LIMIT_REFILL_PER_SECOND", "1")))
        _cache = PrefixCache(redis)
        _endpoint_router = router_impl or EndpointRouter(_cache)
    if router_impl is not None: _endpoint_router = router_impl
    if http_client is not None: _http = http_client
    if batcher is not None: _batcher = batcher
    if audit_flusher is not None: _audit = audit_flusher


async def _transition(endpoint_id: str, old: str, new: str, reason: str) -> None:
    async with SessionLocal() as session:
        await record_health_event(session, EndpointHealthEventWrite(endpoint_id=endpoint_id, from_state=old, to_state=new, reason=reason))
        await session.execute(select(Endpoint).where(Endpoint.id == endpoint_id))
        await session.commit()


def _breaker(endpoint: Endpoint) -> CircuitBreaker:
    key = str(endpoint.id)
    if key not in _breakers:
        async def persist(old: str, new: str, reason: str, endpoint_id=key):
            await _transition(endpoint_id, old, new, reason)
        initial = endpoint.circuit_state.lower()
        _breakers[key] = CircuitBreaker(int(os.getenv("BREAKER_FAILURE_THRESHOLD", "5")), float(os.getenv("BREAKER_LATENCY_MS", "10000")), on_transition=persist, state=initial if initial in {"closed", "open", "half_open"} else "closed")
        if initial == "open": _breakers[key]._opened_at = time.monotonic()
    return _breakers[key]


async def _dispatch(endpoint: Endpoint, request: CompletionRequest, request_id: str) -> tuple[dict[str, Any], float]:
    global _http
    if _http is None: _http = httpx.AsyncClient(timeout=float(os.getenv("WORKER_TIMEOUT_SECONDS", "60")))
    started = time.perf_counter()
    payload = {"model": request.model, "prompt": request.prompt, "input_tokens": request.input_tokens,
               "output_tokens": request.output_tokens, "prefix_hash": request.get_prefix_hash()}
    base_url = endpoint.url.rstrip("/")
    if base_url.endswith("/inference"):
        base_url = base_url[:-len("/inference")]
    response = await _http.post(base_url + "/v1/inference", json=payload, headers={"X-Request-Id": request_id})
    response.raise_for_status()
    return response.json(), (time.perf_counter() - started) * 1000


@router.post("/v1/completions")
async def completions(body: CompletionRequest, request: Request, response: Response,
                      x_request_id: str | None = Header(default=None, alias="X-Request-Id"),
                      idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
                      session: AsyncSession = Depends(get_session)):
    started = time.perf_counter()
    request_id = x_request_id or idempotency_key or str(uuid4())
    cached = await _redis.get(f"inference:idempotency:{request_id}")
    if cached:
        data = json.loads(cached)
        response.headers["X-Idempotent-Replay"] = "true"
        return data
    limit = await _limiter.acquire(f"inference:admission:{body.user_id}")
    if not limit.allowed:
        _metrics["rejected_total"] += 1
        response.headers["Retry-After"] = str(max(1, (limit.retry_after_ms + 999) // 1000))
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": response.headers["Retry-After"]})
    _metrics["requests_total"] += 1
    endpoints = (await session.execute(select(Endpoint).where(Endpoint.model_id == body.model))).scalars().all()
    # Persisted breaker state supplements the live in-process circuit state.
    for ep in endpoints:
        br = _breaker(ep)
        ep.circuit_state = br.state
    ranked = await _endpoint_router.rank(endpoints, latitude=body.latitude, longitude=body.longitude, prefix_hash=body.get_prefix_hash())
    if not ranked: raise HTTPException(503, "no healthy inference endpoints available")
    chosen = ranked[0].endpoint
    candidates = [r.endpoint for r in ranked[1:]]
    await _cache.increment_queue(str(chosen.id))
    try:
        # The batch window is shared by model and chosen region. Release precedes worker dispatch.
        _, batch_wait_ms = await _batcher.submit(body.model, chosen.region_code, {"request_id": request_id})
        primary_breaker = _breaker(chosen)
        if not await primary_breaker.allow():
            candidates = [ep for ep in candidates if await _breaker(ep).allow()]
            if not candidates: raise HTTPException(503, "all inference circuits are open")
            chosen = candidates.pop(0)
            primary_breaker = _breaker(chosen)
        primary_started = time.perf_counter()
        try:
            result = await _dispatch(chosen, body, request_id)
            await primary_breaker.record(success=True, latency_ms=(time.perf_counter() - primary_started) * 1000)
            used, fallback = chosen, False
        except Exception as primary_error:
            await primary_breaker.record(success=False, reason=str(primary_error)[:500])
            if not candidates: raise HTTPException(502, "inference worker failed") from primary_error
            used = candidates[0]
            fallback_breaker = _breaker(used)
            if not await fallback_breaker.allow(): raise HTTPException(503, "fallback circuit is open")
            try:
                result = await _dispatch(used, body, request_id)
                await fallback_breaker.record(success=True, latency_ms=result[1])
            except Exception as exc:
                await fallback_breaker.record(success=False, reason=str(exc)[:500])
                raise HTTPException(502, "fallback inference worker failed") from exc
            fallback = True
        data, worker_ms = result
        if fallback: _metrics["fallback_total"] += 1
        input_tokens = int((data.get("usage") or {}).get("input_tokens", body.input_tokens or 0))
        output_tokens = int((data.get("usage") or {}).get("output_tokens", body.output_tokens))
        in_cost = Decimal(input_tokens) * Decimal(used.input_cost_per_1k) / 1000
        out_cost = Decimal(output_tokens) * Decimal(used.output_cost_per_1k) / 1000
        elapsed = int((time.perf_counter() - started) * 1000)
        data.update({"request_id": request_id, "region_code": used.region_code, "fallback": fallback})
        await _cache.set_worker(body.get_prefix_hash(), str(used.id)) if body.get_prefix_hash() else None
        response.headers["X-Request-Id"] = request_id
        response.headers["X-Region-Code"] = used.region_code
        response.headers["X-Cache-Hit"] = str(bool(data.get("cache_hit", not data.get("cold_prefix", True)))).lower()
        response.headers["X-Batch-Wait-Ms"] = str(int(batch_wait_ms))
        response.headers["X-Latency-Ms"] = str(elapsed)
        _audit.enqueue(AuditLogWrite(request_id=request_id, endpoint_id=used.id, user_id=body.user_id, model_id=body.model,
            region_code=used.region_code, status="fallback" if fallback else "ok", cache_hit=not data.get("cold_prefix", True),
            ttft_ms=data.get("ttft_ms"), total_latency_ms=max(0, elapsed), batch_wait_ms=max(0, int(batch_wait_ms)), input_tokens=input_tokens,
            output_tokens=output_tokens, input_token_cost=in_cost, output_token_cost=out_cost, total_cost=in_cost + out_cost,
            created_at=datetime.now(timezone.utc)))
        serialized = json.dumps(data, separators=(",", ":"))
        await _redis.set(f"inference:idempotency:{request_id}", serialized, ex=int(os.getenv("IDEMPOTENCY_TTL_SECONDS", "86400")))
        return data
    finally:
        await _cache.decrement_queue(str(chosen.id))


@router.get("/metrics", response_class=Response)
async def metrics() -> Response:
    lines = ["# HELP gateway_requests_total Completion requests admitted.", "# TYPE gateway_requests_total counter",
             f"gateway_requests_total {_metrics['requests_total']}", "# TYPE gateway_rejected_total counter",
             f"gateway_rejected_total {_metrics['rejected_total']}", "# TYPE gateway_fallback_total counter",
             f"gateway_fallback_total {_metrics['fallback_total']}", "# TYPE gateway_errors_total counter",
             f"gateway_errors_total {_metrics['errors_total']}", "# TYPE gateway_audit_dropped_total counter",
             f"gateway_audit_dropped_total {_audit.dropped}", "# TYPE gateway_audit_spilled_total counter",
             f"gateway_audit_spilled_total {_audit.spilled}"]
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4; charset=utf-8")
