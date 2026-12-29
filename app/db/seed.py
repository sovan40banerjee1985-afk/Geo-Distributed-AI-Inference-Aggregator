"""Idempotently seed one simulated model endpoint in each region."""

import asyncio
from decimal import Decimal

from app.db.repos import upsert_endpoint
from app.db.schemas import EndpointWrite
from app.db.session import SessionLocal


SEED_ENDPOINTS = (
    EndpointWrite(model_id="simulated-llm", url="https://us-east.example.invalid/inference", region_code="us-east", region_lat=Decimal("37.774900"), region_lon=Decimal("-77.036500"), input_cost_per_1k=Decimal("0.000500"), output_cost_per_1k=Decimal("0.001500"), max_batch_tokens=8192, current_health_status="healthy"),
    EndpointWrite(model_id="simulated-llm", url="https://eu-west.example.invalid/inference", region_code="eu-west", region_lat=Decimal("53.349800"), region_lon=Decimal("-6.260300"), input_cost_per_1k=Decimal("0.000550"), output_cost_per_1k=Decimal("0.001600"), max_batch_tokens=8192, current_health_status="healthy"),
    EndpointWrite(model_id="simulated-llm", url="https://ap-south.example.invalid/inference", region_code="ap-south", region_lat=Decimal("19.076000"), region_lon=Decimal("72.877700"), input_cost_per_1k=Decimal("0.000520"), output_cost_per_1k=Decimal("0.001550"), max_batch_tokens=8192, current_health_status="healthy"),
)


async def seed() -> None:
    async with SessionLocal() as session:
        async with session.begin():
            for endpoint in SEED_ENDPOINTS:
                await upsert_endpoint(session, endpoint)


if __name__ == "__main__":
    asyncio.run(seed())
