"""Redis integration test for atomic token-bucket admission under concurrency."""

import asyncio
import os
import uuid

import pytest
from redis.asyncio import Redis

from app.redis.limiter import RedisTokenBucket


@pytest.mark.asyncio
async def test_parallel_requests_never_over_admit() -> None:
    redis = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)
    key = f"test:rate-limit:{uuid.uuid4()}"
    try:
        limiter = RedisTokenBucket(redis, capacity=23, refill_rate_per_second=0.001)
        results = await asyncio.gather(*(limiter.acquire(key) for _ in range(200)))

        assert sum(result.allowed for result in results) == 23
        assert all(0 <= result.remaining <= 22 for result in results)
        denied = [result for result in results if not result.allowed]
        assert len(denied) == 177
        assert all(result.retry_after_ms > 0 for result in denied)
    finally:
        await redis.delete(key)
        await redis.aclose()
