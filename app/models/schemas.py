"""Pydantic request and response schemas with strict validation."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.domain import DocumentStatus, StageStatus

_USER_ID_PATTERN = re.compile(r"^[a-zA-Z0-9._:@-]{1,128}$")
_CLIENT_REF_PATTERN = re.compile(r"^[a-zA-Z0-9._:/-]{1,128}$")
_CONTROL_CHAR_PATTERN = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def validate_user_id_value(value: str) -> str:
    cleaned = value.strip()
    if not cleaned or not _USER_ID_PATTERN.fullmatch(cleaned):
        raise ValueError(
            "user_id must be 1-128 characters containing only letters, digits, '.', '_', ':', '@', or '-'"
        )
    return cleaned


def _validate_non_empty_text(value: str, field_name: str, max_len: int) -> str:
    if _CONTROL_CHAR_PATTERN.search(value):
        raise ValueError(f"{field_name} must not contain control characters")
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty or whitespace-only")
    if len(cleaned) > max_len:
        raise ValueError(f"{field_name} must not exceed {max_len} characters")
    return cleaned


class SubmitDocumentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: str = Field(..., min_length=1, max_length=128)
    title: str = Field(..., min_length=1, max_length=256)
    content: str = Field(..., min_length=1, max_length=200_000)
    client_doc_ref: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("user_id")
    @classmethod
    def check_user_id(cls, value: str) -> str:
        return validate_user_id_value(value)

    @field_validator("title")
    @classmethod
    def check_title(cls, value: str) -> str:
        return _validate_non_empty_text(value, "title", 256)

    @field_validator("content")
    @classmethod
    def check_content(cls, value: str) -> str:
        return _validate_non_empty_text(value, "content", 200_000)

    @field_validator("client_doc_ref")
    @classmethod
    def check_client_doc_ref(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned or not _CLIENT_REF_PATTERN.fullmatch(cleaned):
            raise ValueError(
                "client_doc_ref must be 1-128 characters containing only letters, digits, '.', '_', ':', '/', or '-'"
            )
        return cleaned


class PatchDocumentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(..., min_length=1, max_length=200_000)
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="Optional optimistic concurrency token matching current content_version.",
    )

    @field_validator("content")
    @classmethod
    def check_content(cls, value: str) -> str:
        return _validate_non_empty_text(value, "content", 200_000)


class StageErrorSchema(BaseModel):
    code: str
    message: str
    failed_at: datetime


class StageStateSchema(BaseModel):
    status: StageStatus
    version: int
    content_hash: str
    attempts: int
    started_at: datetime | None = None
    completed_at: datetime | None = None
    error: StageErrorSchema | None = None


class StagesOverviewSchema(BaseModel):
    processing: StageStateSchema
    enriching: StageStateSchema


class SummaryResultSchema(BaseModel):
    text: str
    content_version: int
    content_hash: str
    produced_at: datetime


class TagsResultSchema(BaseModel):
    items: list[str]
    content_version: int
    content_hash: str
    produced_at: datetime


class FreshnessSchema(BaseModel):
    current_content_version: int
    current_content_hash: str
    summary_version: int | None = None
    summary_hash: str | None = None
    tags_version: int | None = None
    tags_hash: str | None = None
    is_current: bool
    is_stale: bool
    reason: str


class SubmitDocumentResponse(BaseModel):
    document_id: str
    user_id: str
    title: str
    client_doc_ref: str | None = None
    status: DocumentStatus
    content_version: int
    content_hash: str
    cache_hit: bool = False
    idempotent_replay: bool = False
    created_at: datetime


class DocumentResponse(BaseModel):
    document_id: str
    user_id: str
    title: str
    client_doc_ref: str | None = None
    content: str
    content_version: int
    content_hash: str
    status: DocumentStatus
    stages: StagesOverviewSchema
    summary: SummaryResultSchema | None = None
    tags: TagsResultSchema | None = None
    freshness: FreshnessSchema
    created_at: datetime
    updated_at: datetime


class DocumentListResponse(BaseModel):
    items: list[DocumentResponse]
    page: int
    page_size: int
    total: int
    has_next: bool


class DependencyHealth(BaseModel):
    status: Literal["up", "down"]
    latency_ms: float | None = None
    detail: str | None = None


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded", "unhealthy"]
    mongo: DependencyHealth
    redis: DependencyHealth
    worker_pool: dict[str, Any]
