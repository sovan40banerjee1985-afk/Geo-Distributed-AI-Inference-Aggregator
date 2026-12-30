"""Allowlisted structured JSON logs with request-scoped context and safe metadata."""
from __future__ import annotations

import contextvars
import json
import logging
from datetime import datetime, timezone
from typing import Any

from app.core.config import Settings, get_settings

_FIELDS = ("request_id", "trace_id", "region_code", "model_id", "endpoint_id", "cache_hit", "status")
_SAFE_EVENTS = {
    "http.request.started", "http.request.completed", "http.request.failed",
    "completion.idempotent_replay", "completion.admission_rejected", "completion.routed", "completion.succeeded",
    "inference.primary_failed", "inference.fallback_succeeded", "routing.candidates_scored", "routing.no_healthy_candidate",
    "batch.item_queued", "batch.flushed", "breaker.transition", "audit.queue_spilled", "audit.record_dead_lettered",
    "audit.record_dropped", "audit.write_failed", "audit.write_retry_scheduled", "audit.write_succeeded",
}
_log_context: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar("gateway_log_context", default={})


def bind_log_context(**values: Any) -> contextvars.Token:
    """Bind safe structured fields for the current async context."""
    merged = dict(_log_context.get())
    merged.update({key: value for key, value in values.items() if key in _FIELDS and value is not None})
    return _log_context.set(merged)


def update_log_context(**values: Any) -> None:
    merged = dict(_log_context.get())
    merged.update({key: value for key, value in values.items() if key in _FIELDS})
    _log_context.set(merged)


def current_log_context() -> dict[str, Any]:
    return dict(_log_context.get())


def reset_log_context(token: contextvars.Token) -> None:
    _log_context.reset(token)


class JsonLogFormatter(logging.Formatter):
    """Emit a fixed set of fields; prompt/body/auth and arbitrary extras are never serialized."""

    def format(self, record: logging.LogRecord) -> str:
        context = _log_context.get()
        raw_event = record.msg if isinstance(record.msg, str) else ""
        event = raw_event if raw_event in _SAFE_EVENTS else "unstructured_log_redacted"
        output: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": event,
        }
        for field in _FIELDS:
            value = getattr(record, field, getattr(record, f"_gateway_context_{field}", context.get(field)))
            output[field] = value
        # A small, explicit set of non-PII diagnostic fields is supported.
        for field in ("status_code", "input_tokens", "output_tokens", "prefix_hash", "batch_size", "batch_wait_ms", "latency_ms", "retry_count", "dlq_count", "dropped_count", "error_type", "candidate_count", "score", "distance_km", "queue_depth", "cache_affinity", "from_state"):
            if hasattr(record, field):
                output[field] = getattr(record, field)
        return json.dumps(output, ensure_ascii=False, separators=(",", ":"), default=str)


def configure_json_logging(settings: Settings | None = None) -> None:
    config = settings or get_settings()
    root = logging.getLogger()
    if not root.handlers:
        root.addHandler(logging.StreamHandler())
    for handler in root.handlers:
        handler.setFormatter(JsonLogFormatter())
    root.setLevel(config.log_level)
    current_factory = logging.getLogRecordFactory()
    if not getattr(current_factory, "_gateway_context_factory", False):
        def context_factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
            record = current_factory(*args, **kwargs)
            values = _log_context.get()
            for field in _FIELDS:
                setattr(record, f"_gateway_context_{field}", values.get(field))
            return record

        context_factory._gateway_context_factory = True  # type: ignore[attr-defined]
        logging.setLogRecordFactory(context_factory)
