"""Async Redis connection wrapper."""

from __future__ import annotations

import logging
from redis.asyncio import Redis

logger = logging.getLogger(__name__)


class RedisManager:
    """Manages async Redis client lifecycle and health checks."""

    def __init__(self, url: str, socket_timeout_seconds: float = 1.0) -> None:
        self._client: Redis = Redis.from_url(
            url,
            encoding="utf-8",
            decode_responses=True,
            socket_timeout=socket_timeout_seconds,
            socket_connect_timeout=socket_timeout_seconds,
        )

    @property
    def client(self) -> Redis:
        return self._client

    async def ping(self) -> bool:
        result = await self._client.ping()
        return bool(result)

    async def close(self) -> None:
        await self._client.aclose()
