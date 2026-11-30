"""Core domain enums, hashing utilities, and stage state builders."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class DocumentStatus(str, Enum):
    QUEUED = "queued"
    PROCESSING = "processing"
    ENRICHING = "enriching"
    COMPLETED = "completed"
    FAILED = "failed"


class StageStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class StageName(str, Enum):
    PROCESSING = "processing"
    ENRICHING = "enriching"


ACTIVE_PIPELINE_STATUSES: tuple[str, ...] = (
    DocumentStatus.QUEUED.value,
    DocumentStatus.PROCESSING.value,
    DocumentStatus.ENRICHING.value,
)


def utc_now() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


def compute_content_hash(content: str) -> str:
    """Compute canonical SHA-256 hash prefixed with algorithm identifier."""
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return f"sha256:{digest}"


def build_pending_stage(version: int, content_hash: str) -> dict[str, Any]:
    """Build initial stage record bound to a specific (version, content_hash)."""
    return {
        "status": StageStatus.PENDING.value,
        "version": version,
        "content_hash": content_hash,
        "attempts": 0,
        "started_at": None,
        "completed_at": None,
        "error": None,
        "result": None,
    }


def build_completed_stage_from_cache(
    version: int,
    content_hash: str,
    result_payload: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    """Build completed stage record populated from content cache for a specific version."""
    return {
        "status": StageStatus.COMPLETED.value,
        "version": version,
        "content_hash": content_hash,
        "attempts": 0,
        "started_at": now,
        "completed_at": now,
        "error": None,
        "result": {
            **result_payload,
            "content_version": version,
            "content_hash": content_hash,
        },
    }
