"""Validated process settings and request-aware JSON logging."""
from __future__ import annotations

import logging
from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", case_sensitive=False, extra="ignore")

    app_name: str = "Geo-Distributed AI Inference Aggregator"
    environment: str = "development"
    log_level: str = "INFO"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/inference_aggregator"
    redis_url: str = "redis://localhost:6379/0"
    worker_us_east_url: str = "http://worker-us-east:8000"
    worker_eu_west_url: str = "http://worker-eu-west:8000"
    worker_ap_south_url: str = "http://worker-ap-south:8000"

    worker_timeout_seconds: float = Field(default=10, gt=0)
    worker_connect_timeout_seconds: float = Field(default=2, gt=0)
    worker_pool_max_connections: int = Field(default=200, ge=1)

    max_batch_size: int = Field(default=8, ge=1, le=1024)
    flush_timeout_ms: int = Field(default=5, ge=0, le=5000)
    rate_limit_capacity: int = Field(default=60, ge=1)
    rate_limit_refill_per_second: float = Field(default=1, gt=0)
    prefix_cache_ttl_seconds: int = Field(default=300, ge=1)
    idempotency_ttl_seconds: int = Field(default=86400, ge=1)

    audit_queue_max_size: int = Field(default=10000, ge=1)
    audit_shutdown_timeout_seconds: float = Field(default=2, gt=0)

    breaker_failure_threshold: int = Field(default=5, ge=1)
    breaker_latency_threshold_ms: float = Field(default=10000, gt=0)
    breaker_recovery_timeout_seconds: float = Field(default=30, gt=0)
    breaker_window_size: int = Field(default=20, ge=1)

    @field_validator("log_level")
    @classmethod
    def normalize_log_level(cls, value: str) -> str:
        normalized = value.upper()
        if normalized not in logging.getLevelNamesMapping():
            raise ValueError("log_level must name a standard Python logging level")
        return normalized


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
