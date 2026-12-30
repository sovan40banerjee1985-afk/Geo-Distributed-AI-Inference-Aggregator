"""Async, idempotent database operations."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import desc, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Endpoint, EndpointHealthEvent, InferenceAuditLog
from app.db.schemas import AuditLogWrite, EndpointHealthEventWrite, EndpointWrite


async def upsert_endpoint(session: AsyncSession, endpoint: EndpointWrite) -> Endpoint:
    """Insert or update a registry entry identified by model, URL, and region."""
    values = endpoint.model_dump()
    stmt = insert(Endpoint).values(**values).on_conflict_do_update(
        constraint="uq_endpoints_model_url_region",
        set_={key: value for key, value in values.items() if key not in {"model_id", "url", "region_code"}},
    ).returning(Endpoint)
    result = await session.execute(stmt)
    row = result.scalar_one()
    await session.flush()
    return row


async def record_audit_log(session: AsyncSession, audit: AuditLogWrite) -> InferenceAuditLog | None:
    """Append an audit record once; retries on request ID and timestamp do nothing."""
    stmt = insert(InferenceAuditLog).values(**audit.model_dump()).on_conflict_do_nothing(
        constraint="uq_inference_audit_request_created"
    ).returning(InferenceAuditLog)
    result = await session.execute(stmt)
    await session.flush()
    return result.scalar_one_or_none()


async def record_health_event(session: AsyncSession, event: EndpointHealthEventWrite) -> EndpointHealthEvent:
    """Append an endpoint state transition."""
    row = EndpointHealthEvent(**event.model_dump(exclude_none=True))
    session.add(row)
    await session.flush()
    return row


async def get_endpoint(session: AsyncSession, endpoint_id: UUID) -> Endpoint | None:
    """Fetch an endpoint by ID."""
    return await session.get(Endpoint, endpoint_id)


async def list_audit_logs(
    session: AsyncSession,
    *,
    request_id: str | None = None,
    user_id: str | None = None,
    status: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    limit: int = 100,
) -> list[InferenceAuditLog]:
    """Query audit rows by safe debugging filters, newest first, with a bounded result size."""
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    if start_at and end_at and start_at > end_at:
        raise ValueError("start_at must not be after end_at")
    stmt = select(InferenceAuditLog)
    if request_id is not None:
        stmt = stmt.where(InferenceAuditLog.request_id == request_id)
    if user_id is not None:
        stmt = stmt.where(InferenceAuditLog.user_id == user_id)
    if status is not None:
        stmt = stmt.where(InferenceAuditLog.status == status)
    if start_at is not None:
        stmt = stmt.where(InferenceAuditLog.created_at >= start_at)
    if end_at is not None:
        stmt = stmt.where(InferenceAuditLog.created_at <= end_at)
    stmt = stmt.order_by(desc(InferenceAuditLog.created_at)).limit(limit)
    result = await session.execute(stmt)
    return list(result.scalars().all())
