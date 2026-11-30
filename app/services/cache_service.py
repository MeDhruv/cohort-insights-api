"""Content-addressed Redis caching service with graceful degradation."""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any

from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class ContentCacheService:
    """Caches completed summary + tags keyed strictly by content_hash (never document_id)."""

    _KEY_PREFIX = "cache:content:v1:"

    def __init__(self, redis_client: Any, ttl_seconds: int) -> None:
        self._redis = redis_client
        self._ttl_seconds = ttl_seconds

    def _key(self, content_hash: str) -> str:
        return f"{self._KEY_PREFIX}{content_hash}"

    async def get_cached_result(self, content_hash: str) -> dict[str, Any] | None:
        """Fetch cached summary and tags for a content hash, returning None on miss or Redis error."""
        try:
            raw = await self._redis.get(self._key(content_hash))
        except (RedisError, OSError) as exc:
            logger.warning(
                "Redis unavailable during content cache lookup; falling back to pipeline",
                extra={"content_hash": content_hash, "error": str(exc)},
            )
            return None

        if not raw:
            return None

        try:
            parsed = json.loads(raw)
            summary = parsed["summary"]
            tags = parsed["tags"]
            # Convert ISO timestamps back to datetime objects for uniform MongoDB storage
            summary["produced_at"] = datetime.fromisoformat(summary["produced_at"])
            tags["produced_at"] = datetime.fromisoformat(tags["produced_at"])
            return {"summary": summary, "tags": tags}
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning(
                "Corrupt content cache entry ignored",
                extra={"content_hash": content_hash, "error": str(exc)},
            )
            return None

    async def set_cached_result(
        self,
        *,
        content_hash: str,
        summary_text: str,
        summary_produced_at: datetime,
        tags: list[str],
        tags_produced_at: datetime,
    ) -> None:
        """Store completed derived outputs under content_hash with TTL."""
        payload = {
            "content_hash": content_hash,
            "summary": {
                "text": summary_text,
                "produced_at": summary_produced_at.isoformat(),
            },
            "tags": {
                "items": tags,
                "produced_at": tags_produced_at.isoformat(),
            },
        }
        try:
            await self._redis.set(
                self._key(content_hash),
                json.dumps(payload),
                ex=self._ttl_seconds,
            )
        except (RedisError, OSError) as exc:
            logger.warning(
                "Redis unavailable during content cache write; continuing without caching",
                extra={"content_hash": content_hash, "error": str(exc)},
            )
