"""Per-user active-pipeline concurrency limiter backed by Redis with MongoDB fallback."""

from __future__ import annotations

import logging
from typing import Any

from redis.exceptions import RedisError

from app.repositories.document_repo import DocumentRepository

logger = logging.getLogger(__name__)

_ACQUIRE_LUA = """
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
if current >= tonumber(ARGV[1]) then
    return -1
end
local next_val = redis.call("INCR", KEYS[1])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
return next_val
"""

_RELEASE_LUA = """
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
if current <= 0 then
    redis.call("DEL", KEYS[1])
    return 0
end
local next_val = redis.call("DECR", KEYS[1])
if next_val <= 0 then
    redis.call("DEL", KEYS[1])
    return 0
end
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
return next_val
"""


class RateLimitExceededError(Exception):
    """Raised when a user exceeds max concurrent active pipeline jobs."""

    def __init__(self, user_id: str, max_active: int) -> None:
        self.user_id = user_id
        self.max_active = max_active
        super().__init__(
            f"User '{user_id}' has reached the maximum of {max_active} concurrent active documents"
        )


class RateLimitService:
    """Tracks per-user active jobs in {queued, processing, enriching}."""

    def __init__(
        self,
        *,
        redis_client: Any,
        repo: DocumentRepository,
        max_active_jobs: int,
        key_ttl_seconds: int,
    ) -> None:
        self._redis = redis_client
        self._repo = repo
        self._max_active = max_active_jobs
        self._ttl_seconds = key_ttl_seconds

    @staticmethod
    def _key(user_id: str) -> str:
        return f"ratelimit:user:{{{user_id}}}:active_jobs"

    async def acquire_slot(self, user_id: str) -> bool:
        """Attempt to reserve an active pipeline slot for user_id.

        Returns True if Redis handled the reservation, False if degraded to MongoDB check.
        Raises RateLimitExceededError if the limit is reached.
        """
        key = self._key(user_id)
        try:
            result = await self._redis.eval(
                _ACQUIRE_LUA,
                1,
                key,
                str(self._max_active),
                str(self._ttl_seconds),
            )
            if int(result) < 0:
                raise RateLimitExceededError(user_id, self._max_active)
            return True
        except RateLimitExceededError:
            raise
        except (RedisError, OSError) as exc:
            logger.warning(
                "Redis unavailable during rate-limit acquire; falling back to MongoDB count",
                extra={"user_id": user_id, "error": str(exc)},
            )
            active_count = await self._repo.count_active_for_user(user_id)
            if active_count >= self._max_active:
                raise RateLimitExceededError(user_id, self._max_active)
            return False

    async def release_slot(self, user_id: str) -> None:
        """Release one active pipeline slot when a document reaches completed or failed."""
        key = self._key(user_id)
        try:
            await self._redis.eval(_RELEASE_LUA, 1, key, str(self._ttl_seconds))
        except (RedisError, OSError) as exc:
            logger.warning(
                "Redis unavailable during rate-limit release; TTL/reconciliation will clear key",
                extra={"user_id": user_id, "error": str(exc)},
            )
