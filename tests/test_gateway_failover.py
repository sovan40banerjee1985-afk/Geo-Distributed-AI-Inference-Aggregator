"""Gateway behavior tests that do not require external Redis/PostgreSQL services."""
import asyncio
from dataclasses import dataclass

import pytest
from fastapi import HTTPException, Response
from starlette.requests import Request

from app.batching.micro_batcher import MicroBatcher
from app.resilience.circuit_breaker import CircuitBreaker, call_with_fallback


@pytest.mark.asyncio
async def test_idempotent_request_id_retries_replay_same_cached_response():
    """A retry returns the already serialized response before admission or dispatch."""
    class RedisStub:
        values = {}
        async def get(self, key): return self.values.get(key)
        async def set(self, key, value, **kwargs): self.values[key] = value

    import json
    from app.api import routes
    from app.api.routes import CompletionRequest
    redis = RedisStub()
    key = "inference:idempotency:req-123"
    result = {"text": "one execution", "request_id": "req-123"}
    await redis.set(key, json.dumps(result), ex=60)
    old_redis = routes._redis
    routes._redis = redis
    try:
        scope = {"type": "http", "method": "POST", "path": "/v1/completions", "headers": []}
        req = Request(scope)
        for _ in range(2):
            response = Response()
            actual = await routes.completions(CompletionRequest(model="m", prompt="hi"), req, response,
                                              x_request_id="req-123", idempotency_key=None, session=None)
            assert actual == result
            assert response.headers["X-Idempotent-Replay"] == "true"
    finally:
        routes._redis = old_redis


@pytest.mark.asyncio
async def test_breaker_opens_on_503_burst_and_uses_one_fallback_hop():
    @dataclass(frozen=True)
    class Node: name: str

    transitions = []
    async def persist(old, new, reason): transitions.append((old, new))
    primary, backup = Node("primary"), Node("backup")
    breaker = CircuitBreaker(failure_threshold=3, on_transition=persist)
    for _ in range(3): await breaker.record(success=False, reason="upstream 503")
    assert breaker.state == "open"
    calls = []
    async def call(node):
        calls.append(node.name)
        if node == primary: raise RuntimeError("503")
        return {"ok": True}
    fallback_breaker = CircuitBreaker()
    result, selected, did_fallback = await call_with_fallback(
        primary, [backup, Node("third")], call, {primary: CircuitBreaker(), backup: fallback_breaker}
    )
    assert result == {"ok": True}
    assert selected == backup and did_fallback
    assert calls == ["primary", "backup"]
    assert transitions == [("closed", "open")]


@pytest.mark.asyncio
async def test_micro_batcher_releases_up_to_limit_without_unbounded_wait():
    batcher = MicroBatcher(max_batch_size=2, flush_timeout_ms=20)
    first = asyncio.create_task(batcher.submit("m", "r", {"n": 1}))
    second = asyncio.create_task(batcher.submit("m", "r", {"n": 2}))
    a, b = await asyncio.wait_for(asyncio.gather(first, second), timeout=.2)
    assert {a[0]["n"], b[0]["n"]} == {1, 2}
    assert all(0 <= item[1] < 200 for item in (a, b))


@pytest.mark.asyncio
async def test_token_bucket_rejection_is_bounded():
    """The admission helper rejects immediately after its configured capacity."""
    from app.redis.limiter import RedisTokenBucket

    class ScriptRedis:
        tokens = 2
        def register_script(self, _):
            async def script(keys, args):
                if self.tokens:
                    self.tokens -= 1
                    return [1, self.tokens, 0]
                return [0, 0, 1000]
            return script

    limiter = RedisTokenBucket(ScriptRedis(), capacity=2, refill_rate_per_second=1)
    outcomes = await asyncio.gather(*(limiter.acquire("x") for _ in range(5)))
    assert sum(item.allowed for item in outcomes) == 2
    assert all(item.retry_after_ms >= 0 for item in outcomes)


@pytest.mark.asyncio
async def test_gateway_returns_429_when_token_bucket_is_empty():
    from app.api import routes
    from app.api.routes import CompletionRequest
    from app.redis.limiter import RateLimitResult

    class RedisStub:
        async def get(self, key): return None

    class DenyLimiter:
        async def acquire(self, key): return RateLimitResult(False, 0, 1500)

    old_redis, old_limiter = routes._redis, routes._limiter
    routes._redis, routes._limiter = RedisStub(), DenyLimiter()
    try:
        req = Request({"type": "http", "method": "POST", "path": "/v1/completions", "headers": []})
        with pytest.raises(HTTPException) as exc:
            await routes.completions(CompletionRequest(model="m", prompt="hi"), req, Response(),
                                     x_request_id="reject-me", idempotency_key=None, session=None)
        assert exc.value.status_code == 429
        assert exc.value.headers["Retry-After"] == "2"
    finally:
        routes._redis, routes._limiter = old_redis, old_limiter
