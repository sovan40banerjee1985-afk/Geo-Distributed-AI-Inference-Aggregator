"""Short-lived Redis routing affinity and live worker queue-depth helpers."""

from redis.asyncio import Redis

from app.core.config import get_settings


class PrefixCache:
    def __init__(self, redis: Redis, ttl_seconds: int = 300, namespace: str = "inference"):
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        self.redis = redis
        self.ttl_seconds = ttl_seconds
        self.namespace = namespace.rstrip(":")

    def _affinity_key(self, prefix_hash: str) -> str:
        return f"{self.namespace}:prefix:{prefix_hash}"

    def _queue_key(self, worker_id: str) -> str:
        return f"{self.namespace}:queue:{worker_id}"

    async def get_worker(self, prefix_hash: str) -> str | None:
        return await self.redis.get(self._affinity_key(prefix_hash))

    async def set_worker(self, prefix_hash: str, worker_id: str) -> None:
        await self.redis.set(self._affinity_key(prefix_hash), worker_id, ex=self.ttl_seconds)

    async def delete_prefix(self, prefix_hash: str) -> int:
        return int(await self.redis.delete(self._affinity_key(prefix_hash)))

    async def get_queue_depth(self, worker_id: str) -> int:
        return int(await self.redis.get(self._queue_key(worker_id)) or 0)

    async def increment_queue(self, worker_id: str, amount: int = 1) -> int:
        if amount < 0:
            raise ValueError("amount must be non-negative")
        value = int(await self.redis.incrby(self._queue_key(worker_id), amount))
        await self.redis.expire(self._queue_key(worker_id), self.ttl_seconds)
        return value

    async def decrement_queue(self, worker_id: str, amount: int = 1) -> int:
        if amount < 0:
            raise ValueError("amount must be non-negative")
        key = self._queue_key(worker_id)
        value = int(await self.redis.eval(
            "local n=redis.call('DECRBY',KEYS[1],ARGV[1]); if n < 0 then redis.call('SET',KEYS[1],0); return 0 end; return n",
            1,
            key,
            amount,
        ))
        return value


def create_redis_client(url: str | None = None) -> Redis:
    return Redis.from_url(url or get_settings().redis_url, decode_responses=True)
