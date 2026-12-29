"""Pydantic v2 API and repository schemas."""

from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class EndpointWrite(BaseModel):
    model_id: str = Field(min_length=1, max_length=255)
    url: str = Field(min_length=1)
    region_code: str = Field(min_length=1, max_length=32)
    region_lat: Decimal = Field(ge=-90, le=90)
    region_lon: Decimal = Field(ge=-180, le=180)
    input_cost_per_1k: Decimal = Field(ge=0, max_digits=12, decimal_places=6)
    output_cost_per_1k: Decimal = Field(ge=0, max_digits=12, decimal_places=6)
    max_batch_tokens: int = Field(ge=0)
    current_health_status: str = "unknown"
    circuit_state: str = "closed"
    last_heartbeat_at: datetime | None = None


class EndpointRead(EndpointWrite):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    created_at: datetime
    updated_at: datetime


class AuditLogWrite(BaseModel):
    request_id: str = Field(min_length=1, max_length=255)
    endpoint_id: UUID | None = None
    user_id: str = Field(min_length=1, max_length=255)
    model_id: str = Field(min_length=1, max_length=255)
    region_code: str = Field(min_length=1, max_length=32)
    status: Literal["ok", "fallback", "throttled", "error"]
    cache_hit: bool = False
    ttft_ms: int | None = Field(default=None, ge=0)
    total_latency_ms: int = Field(ge=0)
    batch_wait_ms: int = Field(default=0, ge=0)
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    input_token_cost: Decimal = Field(ge=0, max_digits=12, decimal_places=6)
    output_token_cost: Decimal = Field(ge=0, max_digits=12, decimal_places=6)
    total_cost: Decimal = Field(ge=0, max_digits=12, decimal_places=6)
    error_code: str | None = Field(default=None, max_length=128)
    created_at: datetime


class AuditLogRead(AuditLogWrite):
    model_config = ConfigDict(from_attributes=True)
    id: UUID


class EndpointHealthEventWrite(BaseModel):
    endpoint_id: UUID
    from_state: str | None = None
    to_state: str = Field(min_length=1, max_length=32)
    reason: str | None = None
    created_at: datetime | None = None


class EndpointHealthEventRead(EndpointHealthEventWrite):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    created_at: datetime
