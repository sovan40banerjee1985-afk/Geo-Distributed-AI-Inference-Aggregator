"""PostgreSQL-backed test for one-row failover/replay auditing and prompt redaction."""
from __future__ import annotations

import asyncio
import logging
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.exc import SQLAlchemyError

from app.api import routes
from app.audit.flusher import AuditFlusher
from app.core.logging import JsonLogFormatter
from app.db.models import Endpoint, InferenceAuditLog
from app.db.repos import list_audit_logs
from app.db.session import SessionLocal
from app.redis.limiter import RedisTokenBucket
from app.redis.prefix_cache import PrefixCache
from app.routing.router import EndpointRouter
from app.batching.micro_batcher import MicroBatcher


class FakeRedis:
    def __init__(self):
        self.values: dict[str, str] = {}

    def register_script(self, _script):
        async def take(*, keys, args):
            return [1, int(args[0]) - 1, 0]
        return take

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value

    async def incrby(self, key, amount):
        value = int(self.values.get(key, "0")) + amount
        self.values[key] = str(value)
        return value

    async def expire(self, key, seconds):
        return True

    async def eval(self, script, count, key, amount):
        value = max(0, int(self.values.get(key, "0")) - int(amount))
        self.values[key] = str(value)
        return value


@pytest.mark.asyncio
async def test_failed_primary_retry_logs_safely_and_writes_one_audit_row(monkeypatch, caplog):
    try:
        async with SessionLocal() as session:
            await session.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        pytest.skip(f"PostgreSQL integration service is unavailable: {type(exc).__name__}")

    model_id = f"audit-test-{uuid4().hex}"
    request_id = f"audit-retry-{uuid4().hex}"
    secret_prompt = "private-canary-prompt-DO-NOT-LOG-9f77"
    endpoint_ids = [uuid4(), uuid4()]
    endpoints = [
        Endpoint(id=endpoint_ids[0], model_id=model_id, url="http://primary.invalid", region_code="us-east",
                 region_lat=Decimal("0"), region_lon=Decimal("0"), input_cost_per_1k=Decimal("0.001000"),
                 output_cost_per_1k=Decimal("0.002000"), max_batch_tokens=4096,
                 current_health_status="healthy", circuit_state="closed"),
        Endpoint(id=endpoint_ids[1], model_id=model_id, url="http://backup.invalid", region_code="eu-west",
                 region_lat=Decimal("35"), region_lon=Decimal("35"), input_cost_per_1k=Decimal("0.002000"),
                 output_cost_per_1k=Decimal("0.003000"), max_batch_tokens=4096,
                 current_health_status="healthy", circuit_state="closed"),
    ]
    async with SessionLocal() as session:
        session.add_all(endpoints)
        await session.commit()

    call_count = 0

    def worker_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return httpx.Response(503, json={"detail": "simulated primary outage"})
        return httpx.Response(200, json={
            "id": "mock-fallback", "model": model_id, "region_code": "eu-west", "text": "completed",
            "usage": {"input_tokens": 3, "output_tokens": 2},
            "cost": {"input": .000006, "output": .00001, "total": .000016}, "cold_prefix": False,
        })

    fake_redis = FakeRedis()
    fake_http = httpx.AsyncClient(transport=httpx.MockTransport(worker_handler))
    flusher = AuditFlusher(SessionLocal, max_queue_size=8)
    monkeypatch.setattr(routes, "_redis", fake_redis)
    monkeypatch.setattr(routes, "_limiter", RedisTokenBucket(fake_redis, capacity=20, refill_rate_per_second=1))
    monkeypatch.setattr(routes, "_cache", PrefixCache(fake_redis, ttl_seconds=60))
    monkeypatch.setattr(routes, "_endpoint_router", EndpointRouter(PrefixCache(fake_redis, ttl_seconds=60)))
    monkeypatch.setattr(routes, "_batcher", MicroBatcher(max_batch_size=1, flush_timeout_ms=0))
    monkeypatch.setattr(routes, "_http", fake_http)
    monkeypatch.setattr(routes, "_audit", flusher)
    routes._breakers.pop(str(endpoint_ids[0]), None)
    routes._breakers.pop(str(endpoint_ids[1]), None)
    flusher.start()

    from app.main import app

    async def session_override():
        async with SessionLocal() as session:
            yield session

    app.dependency_overrides[routes.get_session] = session_override
    caplog.set_level(logging.INFO)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway.test") as client:
            headers = {"X-Request-Id": request_id, "X-Trace-Id": "trace-test-0123456789abcdef"}
            body = {"model": model_id, "prompt": secret_prompt, "user_id": "user-test",
                    "prefix_hash": "safe-prefix-hash", "input_tokens": 3, "output_tokens": 2,
                    "latitude": 0, "longitude": 0}
            first = await client.post("/v1/completions", json=body, headers=headers)
            replay = await client.post("/v1/completions", json=body, headers=headers)
        assert first.status_code == 200
        assert first.json()["fallback"] is True
        assert replay.status_code == 200
        assert replay.headers["X-Idempotent-Replay"] == "true"
        assert call_count == 2  # primary failure plus one fallback; client replay made no upstream call

        for _ in range(100):
            if flusher.pending_count == 0:
                break
            await asyncio.sleep(.02)
        async with SessionLocal() as session:
            audits = await list_audit_logs(session, request_id=request_id)
        assert len(audits) == 1
        assert audits[0].status == "fallback"

        correlated = [record for record in caplog.records
                      if getattr(record, "_gateway_context_request_id", None) == request_id]
        assert correlated, "expected a structured log correlated to the request ID"
        rendered = "\n".join(JsonLogFormatter().format(record) for record in correlated)
        assert request_id in rendered
        assert "trace-test-0123456789abcdef" in rendered
        assert "safe-prefix-hash" in rendered
        assert secret_prompt not in rendered
        assert secret_prompt not in caplog.text
    finally:
        app.dependency_overrides.pop(routes.get_session, None)
        await flusher.close(timeout=2)
        await fake_http.aclose()
        routes._breakers.pop(str(endpoint_ids[0]), None)
        routes._breakers.pop(str(endpoint_ids[1]), None)
        async with SessionLocal() as session:
            await session.execute(delete(InferenceAuditLog).where(InferenceAuditLog.request_id == request_id))
            await session.execute(delete(Endpoint).where(Endpoint.model_id == model_id))
            await session.commit()
