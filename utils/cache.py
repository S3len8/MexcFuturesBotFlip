import asyncio
import os
import time
from dataclasses import dataclass
from typing import Any

from utils import json_compat as json
from utils.logging_config import get_logger

logger = get_logger(__name__)


@dataclass
class _MemoryItem:
    expires_at: float
    value: Any


class Cache:
    def __init__(self):
        self._memory: dict[str, _MemoryItem] = {}
        self._redis = None
        self._redis_checked = False
        self._lock = asyncio.Lock()

    async def _get_redis(self):
        if self._redis_checked:
            return self._redis
        async with self._lock:
            if self._redis_checked:
                return self._redis
            self._redis_checked = True
            url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
            try:
                import redis.asyncio as redis
                client = redis.from_url(url, decode_responses=True)
                await client.ping()
                self._redis = client
                logger.info("Redis cache connected: %s", url)
            except Exception as exc:
                logger.info("Redis unavailable, using in-memory cache: %s", exc)
                self._redis = None
            return self._redis

    async def get(self, key: str):
        redis = await self._get_redis()
        if redis is not None:
            raw = await redis.get(key)
            return json.loads(raw) if raw else None

        item = self._memory.get(key)
        if not item:
            return None
        if item.expires_at <= time.time():
            self._memory.pop(key, None)
            return None
        return item.value

    async def set(self, key: str, value, ttl: float = 1.0) -> None:
        redis = await self._get_redis()
        if redis is not None:
            await redis.set(key, json.dumps(value), ex=max(1, int(ttl)))
            return
        self._memory[key] = _MemoryItem(time.time() + ttl, value)

    async def get_or_set(self, key: str, ttl: float, loader):
        cached = await self.get(key)
        if cached is not None:
            return cached
        value = await loader()
        await self.set(key, value, ttl)
        return value


cache = Cache()
