"""Idempotently seed one simulated model endpoint in each region."""

import asyncio
from decimal import Decimal

from app.core.config import get_settings
from app.db.repos import upsert_endpoint
from app.db.schemas import EndpointWrite
from app.db.session import SessionLocal


settings = get_settings()
SEED_ENDPOINTS = (
    EndpointWrite(model_id="simulated-llm", url=settings.worker_us_east_url, region_code="us-east", region_lat=Decimal("37.774900"), region_lon=Decimal("-77.036500"), input_cost_per_1k=Decimal("0.000500"), output_cost_per_1k=Decimal("0.001500"), max_batch_tokens=8192, current_health_status="healthy"),
    EndpointWrite(model_id="simulated-llm", url=settings.worker_eu_west_url, region_code="eu-west", region_lat=Decimal("53.349800"), region_lon=Decimal("-6.260300"), input_cost_per_1k=Decimal("0.000550"), output_cost_per_1k=Decimal("0.001600"), max_batch_tokens=8192, current_health_status="healthy"),
    EndpointWrite(model_id="simulated-llm", url=settings.worker_ap_south_url, region_code="ap-south", region_lat=Decimal("19.076000"), region_lon=Decimal("72.877700"), input_cost_per_1k=Decimal("0.000520"), output_cost_per_1k=Decimal("0.001550"), max_batch_tokens=8192, current_health_status="healthy"),
)


async def seed() -> None:
    async with SessionLocal() as session:
        async with session.begin():
            for endpoint in SEED_ENDPOINTS:
                await upsert_endpoint(session, endpoint)


if __name__ == "__main__":
    asyncio.run(seed())
