"""Async, idempotent database operations."""

from uuid import UUID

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
