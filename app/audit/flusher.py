"""Bounded asynchronous audit queue with idempotent database writes."""
from __future__ import annotations

import asyncio
from collections import deque
from typing import Callable

from app.db.repos import record_audit_log


class AuditFlusher:
    def __init__(self, session_factory: Callable, max_queue_size: int = 10_000):
        self.session_factory = session_factory
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue_size)
        self.dropped = 0
        self.spilled = 0
        self._spill: deque = deque(maxlen=max_queue_size)
        self._task: asyncio.Task | None = None
        self._stopping = False

    def start(self) -> None:
        if self._task is None: self._task = asyncio.create_task(self._run())

    def enqueue(self, audit) -> bool:
        try:
            self.queue.put_nowait(audit)
            return True
        except asyncio.QueueFull:
            if len(self._spill) < self._spill.maxlen:
                self._spill.append(audit); self.spilled += 1
            else: self.dropped += 1
            return False

    async def _run(self) -> None:
        while not self._stopping or not self.queue.empty() or self._spill:
            try:
                audit = self.queue.get_nowait()
                from_queue = True
            except asyncio.QueueEmpty:
                if self._spill:
                    audit = self._spill.popleft()
                    from_queue = False
                else:
                    await asyncio.sleep(.02); continue
            try:
                async with self.session_factory() as session:
                    await record_audit_log(session, audit)
                    await session.commit()
            except Exception:
                # Keep a bounded in-memory retry path; overflow is accounted as dropped.
                if len(self._spill) < self._spill.maxlen:
                    self._spill.append(audit); self.spilled += 1
                else: self.dropped += 1
            finally:
                if from_queue: self.queue.task_done()

    async def close(self, timeout: float = 2) -> None:
        self._stopping = True
        if self._task:
            try: await asyncio.wait_for(self._task, timeout)
            except asyncio.TimeoutError: self._task.cancel()
