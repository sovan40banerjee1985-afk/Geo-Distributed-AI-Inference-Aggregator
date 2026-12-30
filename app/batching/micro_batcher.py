"""Per-model/region collection windows with an individual future for each item."""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any
from fastapi import HTTPException

logger = logging.getLogger("gateway.batching")


@dataclass
class BatchItem:
    payload: Any
    future: asyncio.Future[Any]
    enqueued_at: float


class MicroBatcher:
    def __init__(self, max_batch_size: int = 8, flush_timeout_ms: int = 5):
        if max_batch_size < 1 or flush_timeout_ms < 0:
            raise ValueError("batch size must be positive and timeout non-negative")
        self.max_batch_size, self.flush_timeout_ms = max_batch_size, flush_timeout_ms
        self._queues: dict[tuple[str, str], list[BatchItem]] = {}
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._timers: dict[tuple[str, str], asyncio.Task[None]] = {}
        self.degraded_mode = False
        self._closed = False

    async def submit(self, model_id: str, region_code: str, payload: Any) -> tuple[Any, float]:
        key = model_id, region_code
        loop = asyncio.get_running_loop()
        item = BatchItem(payload, loop.create_future(), time.perf_counter())
        if self.degraded_mode or self._closed:
            item.future.set_result(payload)
            return await item.future, 0.0
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            queue = self._queues.setdefault(key, [])
            queue.append(item)
            logger.debug("batch.item_queued", extra={"model_id": model_id, "region_code": region_code,
                                                      "queue_depth": len(queue)})
            if len(queue) >= self.max_batch_size:
                try:
                    self._flush_locked(key)
                except BaseException:
                    self.degraded_mode = True
                    item.future.cancel()
                    asyncio.create_task(self._fail_pending())
                    raise HTTPException(503, "batching temporarily unavailable; retry request",
                                        headers={"Retry-After": "1"})
            elif key not in self._timers:
                self._timers[key] = asyncio.create_task(self._flush_after(key))
        result = await item.future
        return result, (time.perf_counter() - item.enqueued_at) * 1000

    async def _flush_after(self, key: tuple[str, str]) -> None:
        try:
            await asyncio.sleep(self.flush_timeout_ms / 1000)
            async with self._locks[key]:
                self._flush_locked(key)
        except asyncio.CancelledError:
            raise
        except BaseException:
            logger.exception("batch.flush_loop_crashed")
            self.degraded_mode = True
            await self._fail_pending()

    async def _fail_pending(self) -> None:
        error = HTTPException(503, "batching temporarily unavailable; retry request",
                              headers={"Retry-After": "1"})
        for key, lock in list(self._locks.items()):
            async with lock:
                self._timers.pop(key, None)
                for item in self._queues.pop(key, []):
                    if not item.future.done():
                        item.future.set_exception(error)

    async def shutdown(self, deadline: float = 1.0) -> None:
        """Flush queued items before deadline, then cancel any unresolved waiters."""
        self._closed = True
        async def drain():
            for key, lock in list(self._locks.items()):
                async with lock:
                    self._flush_locked(key)
        try:
            await asyncio.wait_for(drain(), max(0.0, deadline))
        except asyncio.TimeoutError:
            pass
        for timer in list(self._timers.values()):
            timer.cancel()
        await asyncio.gather(*self._timers.values(), return_exceptions=True)
        await self._fail_pending()

    def _flush_locked(self, key: tuple[str, str]) -> list[BatchItem]:
        timer = self._timers.pop(key, None)
        if timer and timer is not asyncio.current_task():
            timer.cancel()
        items = self._queues.pop(key, [])
        if items:
            wait_ms = max((time.perf_counter() - item.enqueued_at) * 1000 for item in items)
            logger.info("batch.flushed", extra={"model_id": key[0], "region_code": key[1],
                                                  "batch_size": len(items), "batch_wait_ms": round(wait_ms, 3)})
        # The gateway dispatches each completion independently after this shared release.
        for item in items:
            if not item.future.done():
                item.future.set_result(item.payload)
        return items

    async def resolve_batch(self, model_id: str, region_code: str, results: list[Any]) -> None:
        """Resolve the oldest queued items; useful when a batch processor owns dispatch."""
        key = model_id, region_code
        async with self._locks.setdefault(key, asyncio.Lock()):
            items = self._flush_locked(key)
        for item, result in zip(items, results):
            if not item.future.done(): item.future.set_result(result)

    async def fail_batch(self, model_id: str, region_code: str, error: BaseException) -> None:
        key = model_id, region_code
        async with self._locks.setdefault(key, asyncio.Lock()):
            items = self._flush_locked(key)
        for item in items:
            if not item.future.done(): item.future.set_exception(error)
