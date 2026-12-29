"""FastAPI gateway application."""
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router, _audit, _redis


@asynccontextmanager
async def lifespan(_: FastAPI):
    _audit.start()
    try:
        yield
    finally:
        await _audit.close()
        await _redis.aclose()


app = FastAPI(title="Geo-Distributed AI Inference Aggregator", lifespan=lifespan)
app.include_router(router)
