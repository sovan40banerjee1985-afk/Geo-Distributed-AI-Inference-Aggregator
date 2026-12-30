"""Bounded async audit writer with observable retries and a bounded in-memory DLQ."""
from __future__ import annotations

import asyncio
import logging
import json
import os
from pathlib import Path
from collections import deque
from dataclasses import dataclass
from typing import Callable

from app.core.logging import bind_log_context, current_log_context, reset_log_context
from app.db.repos import record_audit_log

logger = logging.getLogger("gateway.audit")


@dataclass
class AuditQueueEntry:
    audit: object
    attempts: int = 0
    trace_id: str | None = None
    from_spool: bool = False
    spool_file: str | None = None


class AuditFlusher:
    def __init__(self, session_factory: Callable, max_queue_size: int = 10_000, max_retry_attempts: int = 3,
                 spool_path: str | Path = "audit-spool.jsonl", spool_max_bytes: int = 10 * 1024 * 1024):
        if max_queue_size < 1 or max_retry_attempts < 0:
            raise ValueError("queue size must be positive and retry count non-negative")
        self.session_factory = session_factory
        self.spool_path = Path(spool_path)
        self.spool_max_bytes = spool_max_bytes
        self._spool_lock = asyncio.Lock()
        self.queue: asyncio.Queue[AuditQueueEntry] = asyncio.Queue(maxsize=max_queue_size)
        self.dropped = 0
        self.spilled = 0
        self.failed = 0
        self.retry_count = 0
        self.dead_lettered = 0
        self.in_flight = 0
        self.max_retry_attempts = max_retry_attempts
        self._spill: deque[AuditQueueEntry] = deque(maxlen=max_queue_size)
        self.dlq: deque[AuditQueueEntry] = deque(maxlen=max_queue_size)
        self._task: asyncio.Task | None = None
        self._stopping = False

    @property
    def spool_bytes(self) -> int:
        return sum(path.stat().st_size for path in (self.spool_path, self.spool_path.with_suffix(self.spool_path.suffix + ".1")) if path.exists())

    def _append_spool(self, entry: AuditQueueEntry) -> bool:
        row = entry.audit.model_dump(mode="json")
        row["_attempts"] = entry.attempts
        encoded = (json.dumps(row, separators=(",", ":")) + "\n").encode()
        if len(encoded) > self.spool_max_bytes:
            return False
        self.spool_path.parent.mkdir(parents=True, exist_ok=True)
        if self.spool_bytes + len(encoded) > self.spool_max_bytes:
            rotated = self.spool_path.with_suffix(self.spool_path.suffix + ".1")
            try: rotated.unlink()
            except FileNotFoundError: pass
            if self.spool_path.exists(): os.replace(self.spool_path, rotated)
            # Keep newest data while preserving the hard cap.
            if rotated.exists() and rotated.stat().st_size + len(encoded) > self.spool_max_bytes:
                self.dropped += len(rotated.read_text(encoding="utf-8").splitlines())
                rotated.unlink()
        with self.spool_path.open("ab") as handle:
            handle.write(encoded)
        return True

    async def _spool(self, entry: AuditQueueEntry) -> bool:
        async with self._spool_lock:
            ok = self._append_spool(entry)
        if ok:
            self.spilled += 1
            logger.warning("audit.queue_spilled", extra={**self._context(entry), "spool_bytes": self.spool_bytes})
        else:
            self._dead_letter(entry, "audit_spool_full")
        return ok

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run())

    @staticmethod
    def _context(entry: AuditQueueEntry) -> dict[str, object]:
        audit = entry.audit
        endpoint_id = getattr(audit, "endpoint_id", None)
        return {"request_id": getattr(audit, "request_id", None),
                "trace_id": entry.trace_id,
                "model_id": getattr(audit, "model_id", None),
                "region_code": getattr(audit, "region_code", None),
                "endpoint_id": str(endpoint_id) if endpoint_id else None,
                "status": getattr(audit, "status", None)}

    def enqueue(self, audit) -> bool:
        entry = AuditQueueEntry(audit, trace_id=current_log_context().get("trace_id"))
        try:
            self.queue.put_nowait(entry)
            return True
        except asyncio.QueueFull:
            # enqueue is synchronous; local disk append is deliberately bounded by spool_max_bytes.
            if not self._append_spool(entry): self._dead_letter(entry, "audit_spool_full")
            else: self.spilled += 1
            return False

    def _dead_letter(self, entry: AuditQueueEntry, reason: str) -> None:
        if len(self.dlq) < self.dlq.maxlen:
            self.dlq.append(entry)
            self.dead_lettered += 1
            logger.error("audit.record_dead_lettered", extra={**self._context(entry), "retry_count": entry.attempts,
                                                                "dlq_count": len(self.dlq), "error_type": reason})
        else:
            self.dropped += 1
            logger.error("audit.record_dropped", extra={**self._context(entry), "retry_count": entry.attempts,
                                                         "dlq_count": len(self.dlq), "dropped_count": self.dropped,
                                                         "error_type": reason})

    async def _run(self) -> None:
        while not self._stopping or not self.queue.empty() or self._spill or self.spool_bytes:
            try:
                entry = self.queue.get_nowait()
                from_queue = True
            except asyncio.QueueEmpty:
                if self._spill:
                    entry = self._spill.popleft()
                    from_queue = False
                elif self.spool_bytes:
                    entry = await self._pop_spool()
                    if entry is None:
                        await asyncio.sleep(.25)
                        continue
                    from_queue = False
                else:
                    await asyncio.sleep(.02)
                    continue
            context_token = bind_log_context(**self._context(entry))
            self.in_flight += 1
            try:
                async with self.session_factory() as session:
                    await record_audit_log(session, entry.audit)
                    await session.commit()
            except Exception as exc:
                self.failed += 1
                entry.attempts += 1
                logger.error("audit.write_failed", extra={"retry_count": entry.attempts,
                                                            "dlq_count": len(self.dlq),
                                                            "error_type": type(exc).__name__})
                if entry.from_spool or entry.attempts <= self.max_retry_attempts:
                    self.retry_count += 1
                    if not entry.from_spool:
                        await self._spool(entry)
                    logger.warning("audit.write_retry_scheduled", extra={"retry_count": entry.attempts,
                                                                           "dlq_count": len(self.dlq)})
                    await asyncio.sleep(min(.05 * (2 ** (entry.attempts - 1)), .5))
                else:
                    self._dead_letter(entry, "write_failed_or_retry_queue_full")
            else:
                if entry.from_spool:
                    await self._ack_spool(entry.spool_file)
                logger.debug("audit.write_succeeded", extra={"retry_count": entry.attempts,
                                                              "dlq_count": len(self.dlq)})
            finally:
                self.in_flight -= 1
                reset_log_context(context_token)
                if from_queue:
                    self.queue.task_done()

    async def _pop_spool(self) -> AuditQueueEntry | None:
        async with self._spool_lock:
            rotated = self.spool_path.with_suffix(self.spool_path.suffix + ".1")
            source = rotated if rotated.exists() else self.spool_path
            if not source.exists(): return None
            lines = source.read_text(encoding="utf-8").splitlines()
            if not lines: return None
            first = lines[0]
        from app.db.schemas import AuditLogWrite
        raw = json.loads(first)
        attempts = int(raw.pop("_attempts", 0))
        return AuditQueueEntry(AuditLogWrite.model_validate(raw), attempts=attempts, from_spool=True, spool_file=str(source))

    async def _ack_spool(self, spool_file: str | None = None) -> None:
        async with self._spool_lock:
            source = Path(spool_file) if spool_file else self.spool_path
            if not source.exists(): return
            lines = source.read_text(encoding="utf-8").splitlines()
            tmp = source.with_suffix(source.suffix + ".tmp")
            tmp.write_text("\n".join(lines[1:]) + ("\n" if len(lines) > 1 else ""), encoding="utf-8")
            os.replace(tmp, source)

    @property
    def pending_count(self) -> int:
        return self.queue.qsize() + len(self._spill) + self.in_flight

    async def close(self, timeout: float = 2) -> None:
        self._stopping = True
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout)
            except asyncio.TimeoutError:
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)
