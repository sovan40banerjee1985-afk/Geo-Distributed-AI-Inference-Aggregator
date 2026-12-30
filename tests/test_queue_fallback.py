import asyncio
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.audit.flusher import AuditFlusher
from app.batching.micro_batcher import MicroBatcher
from app.db.schemas import AuditLogWrite
from app.redis.limiter import RedisTokenBucket
from app.routing.router import EndpointRouter
from app.resilience.queue_fallback import LocalFallbackLimiter


@pytest.mark.asyncio
async def test_redis_outage_uses_local_limiter_and_skips_prefix_cache():
    class BrokenRedis:
        def register_script(self, _):
            async def fail(**kwargs): raise TimeoutError("redis timeout")
            return fail

    class BrokenCache:
        async def get_worker(self, key): raise ConnectionError("redis down")
        async def get_queue_depth(self, key): raise ConnectionError("redis down")

    redis_limiter = RedisTokenBucket(BrokenRedis(), 2, .01)
    fallback = LocalFallbackLimiter(2, .01)
    with pytest.raises(TimeoutError):
        await redis_limiter.acquire("user")
    assert (await fallback.acquire("user")).allowed
    assert fallback.degraded_mode and fallback.degraded_total == 1

    class Endpoint:
        id = uuid4(); model_id = "m"; current_health_status = "healthy"; circuit_state = "closed"
        region_lat = Decimal("0"); region_lon = Decimal("0")
        input_cost_per_1k = Decimal("0"); output_cost_per_1k = Decimal("0")

    ranked = await EndpointRouter(BrokenCache()).rank([Endpoint()], latitude=0, longitude=0, prefix_hash="p")
    assert len(ranked) == 1 and not ranked[0].cache_affinity


@pytest.mark.asyncio
async def test_batcher_crash_fails_waiters_and_bypasses_later_submissions():
    batcher = MicroBatcher(max_batch_size=4, flush_timeout_ms=5)
    def crash(key): raise RuntimeError("flush crash")
    batcher._flush_locked = crash
    pending = asyncio.create_task(batcher.submit("m", "r", {"n": 1}))
    await asyncio.sleep(.02)
    with pytest.raises(HTTPException) as exc:
        await pending
    assert exc.value.status_code == 503
    assert exc.value.headers["Retry-After"] == "1"
    assert (await batcher.submit("m", "r", {"n": 2}))[0] == {"n": 2}
    await batcher.shutdown()


@pytest.mark.asyncio
async def test_audit_spool_replays_after_database_recovery(tmp_path):
    recovered = False
    saved = set()

    class Session:
        async def __aenter__(self):
            if not recovered: raise ConnectionError("database down")
            return self
        async def __aexit__(self, *args): return False
        async def commit(self): pass

    async def factory(): return Session()

    # Session factories are async context managers in production; use a direct factory object here.
    class Factory:
        def __call__(self): return Session()

    async def record(session, audit):
        saved.add(audit.request_id)

    import app.audit.flusher as module
    original = module.record_audit_log
    module.record_audit_log = record
    try:
        flusher = AuditFlusher(Factory(), max_queue_size=1, spool_path=tmp_path / "audit.jsonl",
                               spool_max_bytes=4096, max_retry_attempts=0)
        flusher.start()
        audit = AuditLogWrite(request_id="audit-once", endpoint_id=None, user_id="u", model_id="m", region_code="r",
            status="ok", total_latency_ms=1, input_tokens=1, output_tokens=1,
            input_token_cost=Decimal("0"), output_token_cost=Decimal("0"), total_cost=Decimal("0"),
            created_at=__import__("datetime").datetime.now(__import__("datetime").timezone.utc))
        flusher.enqueue(audit)
        for _ in range(30):
            if flusher.spool_bytes: break
            await asyncio.sleep(.01)
        assert flusher.spool_bytes > 0
        recovered = True
        for _ in range(100):
            if not flusher.spool_bytes and "audit-once" in saved: break
            await asyncio.sleep(.01)
        assert saved == {"audit-once"}
        assert flusher.spool_bytes == 0
        await flusher.close(.5)
    finally:
        module.record_audit_log = original
