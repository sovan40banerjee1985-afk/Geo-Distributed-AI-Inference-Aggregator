"""Process-local conservative admission fallback for Redis outages."""
from __future__ import annotations

import asyncio
import time
import logging
from dataclasses import dataclass

from app.redis.limiter import RateLimitResult

logger = logging.getLogger("gateway.resilience")


@dataclass
class LocalFallbackLimiter:
    """A local token bucket; limits are per process and intentionally conservative."""
    capacity: int
    refill_rate_per_second: float

    def __post_init__(self):
        if self.capacity < 1 or self.refill_rate_per_second <= 0:
            raise ValueError("capacity and refill rate must be positive")
        self._tokens = float(self.capacity)
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()
        self.degraded_mode = False
        self.degraded_total = 0

    async def acquire(self, key: str, tokens: int = 1) -> RateLimitResult:
        del key
        if tokens < 1:
            raise ValueError("tokens must be positive")
        async with self._lock:
            now = time.monotonic()
            self._tokens = min(self.capacity, self._tokens + (now - self._updated) * self.refill_rate_per_second)
            self._updated = now
            allowed = tokens <= self._tokens
            if allowed:
                self._tokens -= tokens
            retry = 0 if allowed else int((tokens - self._tokens) / self.refill_rate_per_second * 1000 + .999)
            if not self.degraded_mode:
                self.degraded_total += 1
                logger.warning("limiter.degraded_mode", extra={"status": "redis_unavailable"})
            self.degraded_mode = True
            return RateLimitResult(allowed, int(self._tokens), retry)
