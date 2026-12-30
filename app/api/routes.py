"""Inference completion API, admission control, and Prometheus metrics."""
from __future__ import annotations

import hashlib
import json
import logging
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
from app.resilience.queue_fallback import LocalFallbackLimiter
from app.core.config import get_settings
from app.core.logging import bind_log_context, reset_log_context, update_log_context

settings = get_settings()
logger = logging.getLogger("gateway.api")

router = APIRouter()
_redis = create_redis_client()
_limiter = RedisTokenBucket(_redis, settings.rate_limit_capacity, settings.rate_limit_refill_per_second)
_fallback_limiter = LocalFallbackLimiter(settings.rate_limit_capacity, settings.rate_limit_refill_per_second)
_cache = PrefixCache(_redis, ttl_seconds=settings.prefix_cache_ttl_seconds)
_endpoint_router = EndpointRouter(_cache)
_batcher = MicroBatcher(settings.max_batch_size, settings.flush_timeout_ms)
_breakers: dict[str, CircuitBreaker] = {}
_audit = AuditFlusher(SessionLocal, max_queue_size=settings.audit_queue_max_size)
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
    global _redis, _limiter, _fallback_limiter, _cache, _endpoint_router, _batcher, _http, _audit
    if redis is not None:
        _redis = redis
        _limiter = RedisTokenBucket(redis, settings.rate_limit_capacity, settings.rate_limit_refill_per_second)
        _fallback_limiter = LocalFallbackLimiter(settings.rate_limit_capacity, settings.rate_limit_refill_per_second)
        _cache = PrefixCache(redis, ttl_seconds=settings.prefix_cache_ttl_seconds)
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
        _breakers[key] = CircuitBreaker(settings.breaker_failure_threshold, settings.breaker_latency_threshold_ms,
                                        settings.breaker_recovery_timeout_seconds, settings.breaker_window_size,
                                        on_transition=persist, state=initial if initial in {"closed", "open", "half_open"} else "closed")
        if initial == "open": _breakers[key]._opened_at = time.monotonic()
    return _breakers[key]


async def _dispatch(endpoint: Endpoint, request: CompletionRequest, request_id: str) -> tuple[dict[str, Any], float]:
    global _http
    if _http is None:
        timeout = httpx.Timeout(settings.worker_timeout_seconds, connect=settings.worker_connect_timeout_seconds)
        limits = httpx.Limits(max_connections=settings.worker_pool_max_connections)
        _http = httpx.AsyncClient(timeout=timeout, limits=limits)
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
    request_id = x_request_id or idempotency_key or getattr(request.state, "request_id", None) or str(uuid4())
    try:
        cached = await _redis.get(f"inference:idempotency:{request_id}")
    except Exception as exc:
        cached = None
        logger.warning("completion.idempotency_cache_bypassed", extra={"error_type": type(exc).__name__})
    if cached:
        data = json.loads(cached)
        response.headers["X-Idempotent-Replay"] = "true"
        logger.info("completion.idempotent_replay", extra={"model_id": body.model, "status": "replayed", "cache_hit": True})
        return data
    endpoints = (await session.execute(select(Endpoint).where(Endpoint.model_id == body.model))).scalars().all()
    # Persisted breaker state supplements the live in-process circuit state.
    for ep in endpoints:
        br = _breaker(ep)
        ep.circuit_state = br.state
    ranked = await _endpoint_router.rank(endpoints, latitude=body.latitude, longitude=body.longitude, prefix_hash=body.get_prefix_hash())
    if not ranked: raise HTTPException(503, "no healthy inference endpoints available")
    chosen = ranked[0].endpoint
    admission_region = chosen.region_code
    try:
        limit = await _limiter.acquire(f"inference:admission:{admission_region}:{body.user_id}")
    except Exception as exc:
        logger.warning("limiter.redis_unavailable", extra={"error_type": type(exc).__name__})
        limit = await _fallback_limiter.acquire(f"inference:admission:{admission_region}:{body.user_id}")
    if not limit.allowed:
        _metrics["rejected_total"] += 1
        response.headers["Retry-After"] = str(max(1, (limit.retry_after_ms + 999) // 1000))
        logger.warning("completion.admission_rejected", extra={"model_id": body.model, "region_code": admission_region,
                                                               "status": 429, "input_tokens": body.input_tokens,
                                                               "output_tokens": body.output_tokens,
                                                               "prefix_hash": body.get_prefix_hash()})
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": response.headers["Retry-After"]})
    _metrics["requests_total"] += 1
    candidates = [r.endpoint for r in ranked[1:]]
    queued_endpoint_ids = [str(chosen.id)]
    try: await _cache.increment_queue(queued_endpoint_ids[0])
    except Exception as exc: logger.warning("routing.queue_depth_unavailable", extra={"error_type": type(exc).__name__})
    log_token = bind_log_context(request_id=request_id, model_id=body.model, region_code=chosen.region_code,
                                 endpoint_id=str(chosen.id), status="admitted")
    logger.info("completion.routed", extra={"model_id": body.model, "region_code": chosen.region_code,
                                            "endpoint_id": str(chosen.id), "prefix_hash": body.get_prefix_hash(),
                                            "input_tokens": body.input_tokens, "output_tokens": body.output_tokens})
    try:
        # The batch window is shared by model and chosen region. Release precedes worker dispatch.
        _, batch_wait_ms = await _batcher.submit(body.model, chosen.region_code, {"request_id": request_id})
        primary_breaker = _breaker(chosen)
        if not await primary_breaker.allow():
            candidates = [ep for ep in candidates if await _breaker(ep).allow()]
            if not candidates: raise HTTPException(503, "all inference circuits are open")
            chosen = candidates.pop(0)
            try: await _cache.increment_queue(str(chosen.id))
            except Exception: pass
            queued_endpoint_ids.append(str(chosen.id))
            update_log_context(region_code=chosen.region_code, endpoint_id=str(chosen.id), status="admitted")
            primary_breaker = _breaker(chosen)
        primary_started = time.perf_counter()
        try:
            result = await _dispatch(chosen, body, request_id)
            await primary_breaker.record(success=True, latency_ms=(time.perf_counter() - primary_started) * 1000)
            used, fallback = chosen, False
        except Exception as primary_error:
            await primary_breaker.record(success=False, reason=str(primary_error)[:500])
            logger.warning("inference.primary_failed", extra={"model_id": body.model, "region_code": chosen.region_code,
                                                               "endpoint_id": str(chosen.id), "status": "failed",
                                                               "error_type": type(primary_error).__name__})
            if not candidates: raise HTTPException(502, "inference worker failed") from primary_error
            used = candidates[0]
            try: await _cache.increment_queue(str(used.id))
            except Exception: pass
            queued_endpoint_ids.append(str(used.id))
            update_log_context(region_code=used.region_code, endpoint_id=str(used.id), status="fallback")
            fallback_breaker = _breaker(used)
            if not await fallback_breaker.allow(): raise HTTPException(503, "fallback circuit is open")
            try:
                result = await _dispatch(used, body, request_id)
                await fallback_breaker.record(success=True, latency_ms=result[1])
                logger.info("inference.fallback_succeeded", extra={"model_id": body.model, "region_code": used.region_code,
                                                                     "endpoint_id": str(used.id), "status": "fallback"})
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
        if body.get_prefix_hash():
            try: await _cache.set_worker(body.get_prefix_hash(), str(used.id))
            except Exception as exc: logger.warning("routing.prefix_cache_write_bypassed", extra={"error_type": type(exc).__name__})
        response.headers["X-Request-Id"] = request_id
        response.headers["X-Region-Code"] = used.region_code
        response.headers["X-Cache-Hit"] = str(bool(data.get("cache_hit", not data.get("cold_prefix", True)))).lower()
        response.headers["X-Batch-Wait-Ms"] = str(int(batch_wait_ms))
        response.headers["X-Latency-Ms"] = str(elapsed)
        cache_hit = not data.get("cold_prefix", True)
        update_log_context(region_code=used.region_code, endpoint_id=str(used.id), cache_hit=cache_hit,
                           status="fallback" if fallback else "ok")
        logger.info("completion.succeeded", extra={"model_id": body.model, "region_code": used.region_code,
                                                    "endpoint_id": str(used.id), "cache_hit": cache_hit,
                                                    "status": "fallback" if fallback else "ok",
                                                    "input_tokens": input_tokens, "output_tokens": output_tokens,
                                                    "latency_ms": elapsed})
        _audit.enqueue(AuditLogWrite(request_id=request_id, endpoint_id=used.id, user_id=body.user_id, model_id=body.model,
            region_code=used.region_code, status="fallback" if fallback else "ok", cache_hit=not data.get("cold_prefix", True),
            ttft_ms=data.get("ttft_ms"), total_latency_ms=max(0, elapsed), batch_wait_ms=max(0, int(batch_wait_ms)), input_tokens=input_tokens,
            output_tokens=output_tokens, input_token_cost=in_cost, output_token_cost=out_cost, total_cost=in_cost + out_cost,
            created_at=datetime.now(timezone.utc)))
        serialized = json.dumps(data, separators=(",", ":"))
        try: await _redis.set(f"inference:idempotency:{request_id}", serialized, ex=settings.idempotency_ttl_seconds)
        except Exception as exc: logger.warning("completion.idempotency_cache_write_bypassed", extra={"error_type": type(exc).__name__})
        return data
    finally:
        for endpoint_id in queued_endpoint_ids:
            try: await _cache.decrement_queue(endpoint_id)
            except Exception: pass
        reset_log_context(log_token)


@router.get("/metrics", response_class=Response)
async def metrics() -> Response:
    lines = ["# HELP gateway_requests_total Completion requests admitted.", "# TYPE gateway_requests_total counter",
             f"gateway_requests_total {_metrics['requests_total']}", "# TYPE gateway_rejected_total counter",
             f"gateway_rejected_total {_metrics['rejected_total']}", "# TYPE gateway_fallback_total counter",
             f"gateway_fallback_total {_metrics['fallback_total']}", "# TYPE gateway_errors_total counter",
             f"gateway_errors_total {_metrics['errors_total']}", "# TYPE gateway_audit_dropped_total counter",
             f"gateway_audit_dropped_total {_audit.dropped}", "# TYPE gateway_audit_spilled_total counter",
             f"gateway_audit_spilled_total {_audit.spilled}", "# TYPE gateway_audit_queue_depth gauge",
             f"gateway_audit_queue_depth {_audit.pending_count}", "# TYPE gateway_audit_failed_total counter",
             f"gateway_audit_failed_total {_audit.failed}", "# TYPE gateway_audit_retry_total counter",
             f"gateway_audit_retry_total {_audit.retry_count}", "# TYPE gateway_audit_dead_letter_total counter",
             f"gateway_audit_dead_letter_total {_audit.dead_lettered}", "# TYPE gateway_audit_dlq_depth gauge",
             f"gateway_audit_dlq_depth {len(_audit.dlq)}", "# TYPE audit_spool_bytes gauge",
             f"audit_spool_bytes {_audit.spool_bytes}", "# TYPE audit_dropped_total counter",
             f"audit_dropped_total {_audit.dropped}", "# TYPE gateway_limiter_degraded_mode gauge",
             f"gateway_limiter_degraded_mode {int(_fallback_limiter.degraded_mode)}", "# TYPE gateway_limiter_degraded_total counter",
             f"gateway_limiter_degraded_total {_fallback_limiter.degraded_total}"]
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4; charset=utf-8")
