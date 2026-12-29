"""Atomic async Redis token bucket rate limiter."""

from dataclasses import dataclass
import os
from typing import Any

from redis.asyncio import Redis


TOKEN_BUCKET_LUA = r"""
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local now = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
local bucket = redis.call('HMGET', key, 'tokens', 'updated_at')
local tokens = tonumber(bucket[1])
local updated_at = tonumber(bucket[2])
if tokens == nil then tokens = capacity end
if updated_at == nil then updated_at = now end
local elapsed = math.max(0, now - updated_at)
tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
local allowed = 0
local retry_after_ms = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  retry_after_ms = math.ceil((requested - tokens) / refill_per_ms)
end
redis.call('HSET', key, 'tokens', tokens, 'updated_at', now)
redis.call('PEXPIRE', key, ttl_ms)
return {allowed, math.floor(tokens), retry_after_ms}
"""


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining: int
    retry_after_ms: int


class RedisTokenBucket:
    """A Redis-backed bucket; capacity and refill rate are shared by all callers."""

    def __init__(self, redis: Redis, capacity: int, refill_rate_per_second: float):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        if refill_rate_per_second <= 0:
            raise ValueError("refill_rate_per_second must be positive")
        self.redis = redis
        self.capacity = capacity
        self.refill_rate_per_second = refill_rate_per_second
        self._script = redis.register_script(TOKEN_BUCKET_LUA)

    async def acquire(self, key: str, tokens: int = 1) -> RateLimitResult:
        """Attempt to consume tokens and return remaining capacity and retry delay."""
        import time

        if tokens <= 0:
            raise ValueError("tokens must be positive")
        if tokens > self.capacity:
            return RateLimitResult(False, 0, int(tokens / self.refill_rate_per_second * 1000 + 0.999))
        now_ms = time.time_ns() // 1_000_000
        ttl_ms = max(1000, int(self.capacity / self.refill_rate_per_second * 2000))
        raw = await self._script(
            keys=[key],
            args=[self.capacity, self.refill_rate_per_second / 1000, tokens, now_ms, ttl_ms],
        )
        return RateLimitResult(bool(int(raw[0])), int(raw[1]), int(raw[2]))


def create_redis_client(url: str | None = None) -> Redis:
    """Create an async Redis client using REDIS_URL by default."""
    return Redis.from_url(url or os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)
