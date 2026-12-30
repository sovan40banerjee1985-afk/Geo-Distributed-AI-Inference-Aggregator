"""FastAPI gateway application."""
from contextlib import asynccontextmanager
import logging
from uuid import uuid4

from fastapi import FastAPI

from app.api import routes as gateway_routes
from app.api.routes import router
from app.core.config import get_settings
from app.core.logging import bind_log_context, configure_json_logging, reset_log_context, update_log_context

settings = get_settings()
configure_json_logging(settings)
logger = logging.getLogger("gateway")


@asynccontextmanager
async def lifespan(_: FastAPI):
    gateway_routes._audit.start()
    try:
        yield
    finally:
        await gateway_routes._batcher.shutdown(settings.audit_shutdown_timeout_seconds)
        await gateway_routes._audit.close(settings.audit_shutdown_timeout_seconds)
        if gateway_routes._http is not None:
            await gateway_routes._http.aclose()
        await gateway_routes._redis.aclose()


app = FastAPI(title=settings.app_name, lifespan=lifespan)
app.include_router(router)


@app.middleware("http")
async def request_context(request, call_next):
    request_id = request.headers.get("X-Request-Id") or request.headers.get("Idempotency-Key") or str(uuid4())
    trace_id = request.headers.get("X-Trace-Id")
    if not trace_id:
        traceparent = request.headers.get("traceparent", "")
        pieces = traceparent.split("-")
        trace_id = pieces[1] if len(pieces) == 4 and len(pieces[1]) == 32 else None
    request.state.request_id = request_id
    token = bind_log_context(request_id=request_id, trace_id=trace_id)
    logger.info("http.request.started")
    try:
        response = await call_next(request)
        response.headers["X-Request-Id"] = request_id
        update_log_context(status=response.status_code)
        logger.info("http.request.completed", extra={"status_code": response.status_code})
        return response
    except Exception:
        update_log_context(status="error")
        logger.exception("http.request.failed")
        raise
    finally:
        reset_log_context(token)
