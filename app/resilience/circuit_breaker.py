"""Async endpoint circuit breaker and bounded one-hop failover."""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Awaitable, Callable, TypeVar

T = TypeVar("T")
logger = logging.getLogger("gateway.breaker")


@dataclass
class CircuitBreaker:
    failure_threshold: int = 5
    latency_threshold_ms: float = 10_000
    recovery_timeout_s: float = 30
    window_size: int = 20
    on_transition: Callable[[str, str, str], Awaitable[None]] | None = None
    state: str = "closed"
    _failures: deque[bool] = field(default_factory=deque)
    _opened_at: float | None = None
    _probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def _set_state(self, state: str, reason: str) -> None:
        old, self.state = self.state, state
        if old != state:
            logger.warning("breaker.transition", extra={"status": state, "from_state": old})
        if old != state and self.on_transition:
            await self.on_transition(old, state, reason)

    async def allow(self) -> bool:
        if self.state == "half_open":
            return False
        if self.state == "open" and self._opened_at is not None and time.monotonic() - self._opened_at >= self.recovery_timeout_s:
            if self._probe_lock.locked(): return False
            await self._probe_lock.acquire()
            await self._set_state("half_open", "recovery timeout elapsed")
        return self.state != "open"

    async def record(self, *, success: bool, latency_ms: float = 0, reason: str = "request failure") -> None:
        if self.state == "half_open":
            if success:
                self._failures.clear()
                if self._probe_lock.locked(): self._probe_lock.release()
                await self._set_state("closed", "half-open probe succeeded")
            else:
                if self._probe_lock.locked(): self._probe_lock.release()
                self._opened_at = time.monotonic()
                await self._set_state("open", reason)
            return
        self._failures.append(not success or latency_ms >= self.latency_threshold_ms)
        while len(self._failures) > self.window_size: self._failures.popleft()
        if self.state == "closed" and sum(self._failures) >= self.failure_threshold:
            self._opened_at = time.monotonic()
            await self._set_state("open", reason)


async def call_with_fallback(primary, fallback_candidates, call: Callable[[object], Awaitable[T]], breakers: dict[object, CircuitBreaker]) -> tuple[T, object, bool]:
    """Try primary and at most one healthy fallback candidate."""
    for endpoint in [primary, *list(fallback_candidates)[:1]]:
        breaker = breakers.get(endpoint)
        if breaker and not await breaker.allow():
            continue
        started = time.perf_counter()
        try:
            result = await call(endpoint)
            if breaker: await breaker.record(success=True, latency_ms=(time.perf_counter() - started) * 1000)
            return result, endpoint, endpoint != primary
        except Exception:
            if breaker: await breaker.record(success=False, reason="upstream request failed")
            if endpoint != primary: raise
            if endpoint != primary: raise
    raise RuntimeError("no healthy inference endpoint available")
