"""Health-aware, cost/latency conscious endpoint selection."""
from __future__ import annotations

import math
import logging
from dataclasses import dataclass
from typing import Iterable

from app.db.models import Endpoint
from app.redis.prefix_cache import PrefixCache

logger = logging.getLogger("gateway.routing")


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two coordinates."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlat, dlon = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dlat / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlon / 2) ** 2
    return 6371.0088 * 2 * math.asin(math.sqrt(min(1.0, a)))


@dataclass(frozen=True)
class ScoredEndpoint:
    endpoint: Endpoint
    score: float
    distance_km: float
    queue_depth: int
    cache_affinity: bool


class EndpointRouter:
    def __init__(self, prefix_cache: PrefixCache, *, distance_weight: float = 1.0,
                 price_weight: float = 1000.0, queue_weight: float = 100.0,
                 cache_bonus: float = 500.0):
        self.prefix_cache = prefix_cache
        self.distance_weight = distance_weight
        self.price_weight = price_weight
        self.queue_weight = queue_weight
        self.cache_bonus = cache_bonus

    async def rank(self, endpoints: Iterable[Endpoint], *, latitude: float, longitude: float,
                   prefix_hash: str | None = None) -> list[ScoredEndpoint]:
        affinity_worker = None
        if prefix_hash:
            try:
                affinity_worker = await self.prefix_cache.get_worker(prefix_hash)
            except Exception as exc:
                logger.warning("routing.prefix_cache_bypassed", extra={"error_type": type(exc).__name__})
        ranked = []
        for endpoint in endpoints:
            if endpoint.current_health_status.lower() not in {"healthy", "up", "ok"}:
                continue
            if endpoint.circuit_state.lower() not in {"closed", "half_open"}:
                continue
            try:
                depth = await self.prefix_cache.get_queue_depth(str(endpoint.id))
            except Exception as exc:
                logger.warning("routing.queue_depth_unavailable", extra={"error_type": type(exc).__name__})
                depth = 0
            distance = haversine_km(latitude, longitude, float(endpoint.region_lat), float(endpoint.region_lon))
            price = float(endpoint.input_cost_per_1k) + float(endpoint.output_cost_per_1k)
            affinity = affinity_worker == str(endpoint.id)
            score = distance * self.distance_weight + price * self.price_weight + depth * self.queue_weight
            if affinity:
                score -= self.cache_bonus
            ranked.append(ScoredEndpoint(endpoint, score, distance, depth, affinity))
        ranked.sort(key=lambda item: item.score)
        if ranked:
            best = ranked[0]
            logger.info("routing.candidates_scored", extra={"model_id": best.endpoint.model_id,
                                                             "region_code": best.endpoint.region_code,
                                                             "endpoint_id": str(best.endpoint.id),
                                                             "candidate_count": len(ranked), "score": round(best.score, 3),
                                                             "distance_km": round(best.distance_km, 2),
                                                             "queue_depth": best.queue_depth,
                                                             "cache_affinity": best.cache_affinity})
        else:
            logger.warning("routing.no_healthy_candidate")
        return ranked

    async def choose(self, endpoints: Iterable[Endpoint], *, latitude: float, longitude: float,
                     prefix_hash: str | None = None) -> ScoredEndpoint | None:
        ranked = await self.rank(endpoints, latitude=latitude, longitude=longitude, prefix_hash=prefix_hash)
        return ranked[0] if ranked else None
