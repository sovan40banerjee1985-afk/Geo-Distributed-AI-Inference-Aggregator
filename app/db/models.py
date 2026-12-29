"""SQLAlchemy 2.0 ORM mappings for persistent control and audit data."""

from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    Boolean, CheckConstraint, DateTime, ForeignKey, Index, Integer, Numeric,
    String, Text, UniqueConstraint, func, text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base shared by all database models."""


class Endpoint(Base):
    __tablename__ = "endpoints"
    __table_args__ = (
        UniqueConstraint("model_id", "url", "region_code", name="uq_endpoints_model_url_region"),
        CheckConstraint("input_cost_per_1k >= 0", name="ck_endpoints_input_cost_nonnegative"),
        CheckConstraint("output_cost_per_1k >= 0", name="ck_endpoints_output_cost_nonnegative"),
        CheckConstraint("max_batch_tokens >= 0", name="ck_endpoints_max_batch_tokens_nonnegative"),
        Index("ix_endpoints_model_region", "model_id", "region_code"),
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    model_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    region_code: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    region_lat: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    region_lon: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    input_cost_per_1k: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    output_cost_per_1k: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    max_batch_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    current_health_status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="unknown")
    circuit_state: Mapped[str] = mapped_column(String(32), nullable=False, server_default="closed")
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())


class InferenceAuditLog(Base):
    __tablename__ = "inference_audit_logs"
    __table_args__ = (
        UniqueConstraint("request_id", "created_at", name="uq_inference_audit_request_created"),
        CheckConstraint("status IN ('ok', 'fallback', 'throttled', 'error')", name="ck_inference_audit_status"),
        CheckConstraint("ttft_ms IS NULL OR ttft_ms >= 0", name="ck_inference_audit_ttft_nonnegative"),
        CheckConstraint("total_latency_ms >= 0", name="ck_inference_audit_latency_nonnegative"),
        CheckConstraint("batch_wait_ms >= 0", name="ck_inference_audit_batch_wait_nonnegative"),
        CheckConstraint("input_tokens >= 0 AND output_tokens >= 0", name="ck_inference_audit_tokens_nonnegative"),
        CheckConstraint("input_token_cost >= 0 AND output_token_cost >= 0 AND total_cost >= 0", name="ck_inference_audit_costs_nonnegative"),
        Index("ix_inference_audit_user_created", "user_id", text("created_at DESC")),
        Index("ix_inference_audit_model_created", "model_id", text("created_at DESC")),
        Index("ix_inference_audit_endpoint_created", "endpoint_id", text("created_at DESC")),
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    request_id: Mapped[str] = mapped_column(String(255), nullable=False)
    endpoint_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True), ForeignKey("endpoints.id", ondelete="SET NULL"))
    user_id: Mapped[str] = mapped_column(String(255), nullable=False)
    model_id: Mapped[str] = mapped_column(String(255), nullable=False)
    region_code: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    cache_hit: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    ttft_ms: Mapped[int | None] = mapped_column(Integer)
    total_latency_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    batch_wait_ms: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    input_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    output_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    input_token_cost: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    output_token_cost: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    total_cost: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    error_code: Mapped[str | None] = mapped_column(String(128))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True, nullable=False, server_default=func.now())


class EndpointHealthEvent(Base):
    __tablename__ = "endpoint_health_events"
    __table_args__ = (
        CheckConstraint("from_state IS NULL OR length(from_state) > 0", name="ck_health_event_from_state_nonempty"),
        CheckConstraint("length(to_state) > 0", name="ck_health_event_to_state_nonempty"),
        Index("ix_endpoint_health_events_endpoint_created", "endpoint_id", text("created_at DESC")),
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    endpoint_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), ForeignKey("endpoints.id", ondelete="CASCADE"), nullable=False)
    from_state: Mapped[str | None] = mapped_column(String(32))
    to_state: Mapped[str] = mapped_column(String(32), nullable=False)
    reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
