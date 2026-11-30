"""Document orchestration service and self-verifying response projection."""

from __future__ import annotations

import logging
import uuid
from typing import Any

from app.models.domain import (
    ACTIVE_PIPELINE_STATUSES,
    DocumentStatus,
    StageName,
    StageStatus,
    build_completed_stage_from_cache,
    build_pending_stage,
    compute_content_hash,
    utc_now,
)
from app.models.schemas import (
    DocumentListResponse,
    DocumentResponse,
    FreshnessSchema,
    PatchDocumentRequest,
    StageErrorSchema,
    StagesOverviewSchema,
    StageStateSchema,
    SubmitDocumentRequest,
    SubmitDocumentResponse,
    SummaryResultSchema,
    TagsResultSchema,
)
from app.repositories.document_repo import (
    DocumentRepository,
    DuplicateClientRefError,
    VersionConflictError,
)
from app.services.cache_service import ContentCacheService
from app.services.pipeline_worker import PipelineWorkerPool
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)


class DocumentNotFoundError(Exception):
    """Raised when document does not exist or caller is not the owner."""


class ClientRefConflictError(Exception):
    """Raised when client_doc_ref collides with different content or different owner."""


def _serialize_stage(stage_doc: dict[str, Any]) -> StageStateSchema:
    err = stage_doc.get("error")
    return StageStateSchema(
        status=StageStatus(stage_doc["status"]),
        version=stage_doc["version"],
        content_hash=stage_doc["content_hash"],
        attempts=stage_doc["attempts"],
        started_at=stage_doc.get("started_at"),
        completed_at=stage_doc.get("completed_at"),
        error=StageErrorSchema(**err) if err else None,
    )


def serialize_document(doc: dict[str, Any]) -> DocumentResponse:
    """Serialize a MongoDB document and verify derived-field provenance.

    A derived summary or tag list is surfaced only when its stored
    (content_version, content_hash) matches the document's current version and
    hash, and tags are only surfaced alongside a matching-version summary.
    """
    current_version: int = doc["content_version"]
    current_hash: str = doc["content_hash"]
    doc_status = DocumentStatus(doc["status"])

    proc_stage = doc["stages"]["processing"]
    enrich_stage = doc["stages"]["enriching"]

    raw_summary = proc_stage.get("result")
    raw_tags = enrich_stage.get("result")

    summary_valid = (
        raw_summary is not None
        and raw_summary.get("content_version") == current_version
        and raw_summary.get("content_hash") == current_hash
    )
    tags_valid = (
        summary_valid
        and raw_tags is not None
        and raw_tags.get("content_version") == current_version
        and raw_tags.get("content_hash") == current_hash
    )

    summary_schema = (
        SummaryResultSchema(
            text=raw_summary["text"],
            content_version=raw_summary["content_version"],
            content_hash=raw_summary["content_hash"],
            produced_at=raw_summary["produced_at"],
        )
        if summary_valid
        else None
    )
    tags_schema = (
        TagsResultSchema(
            items=raw_tags["items"],
            content_version=raw_tags["content_version"],
            content_hash=raw_tags["content_hash"],
            produced_at=raw_tags["produced_at"],
        )
        if tags_valid
        else None
    )

    is_current = (
        doc_status == DocumentStatus.COMPLETED and summary_valid and tags_valid
    )

    if is_current:
        reason = "up_to_date"
    elif (raw_summary is not None and not summary_valid) or (
        raw_tags is not None and not tags_valid
    ):
        reason = "version_mismatch"
    elif doc_status == DocumentStatus.QUEUED:
        reason = "queued_for_processing"
    elif doc_status == DocumentStatus.PROCESSING:
        reason = "processing_in_progress"
    elif doc_status == DocumentStatus.ENRICHING:
        reason = "enriching_in_progress"
    elif doc_status == DocumentStatus.FAILED:
        if enrich_stage["status"] == StageStatus.FAILED.value:
            reason = "enriching_failed"
        else:
            reason = "processing_failed"
    else:
        reason = "not_yet_completed"

    freshness = FreshnessSchema(
        current_content_version=current_version,
        current_content_hash=current_hash,
        summary_version=raw_summary.get("content_version") if raw_summary else None,
        summary_hash=raw_summary.get("content_hash") if raw_summary else None,
        tags_version=raw_tags.get("content_version") if raw_tags else None,
        tags_hash=raw_tags.get("content_hash") if raw_tags else None,
        is_current=is_current,
        is_stale=not is_current,
        reason=reason,
    )

    return DocumentResponse(
        document_id=str(doc["_id"]),
        user_id=doc["user_id"],
        title=doc["title"],
        client_doc_ref=doc.get("client_doc_ref"),
        content=doc["content"],
        content_version=current_version,
        content_hash=current_hash,
        status=doc_status,
        stages=StagesOverviewSchema(
            processing=_serialize_stage(proc_stage),
            enriching=_serialize_stage(enrich_stage),
        ),
        summary=summary_schema,
        tags=tags_schema,
        freshness=freshness,
        created_at=doc["created_at"],
        updated_at=doc["updated_at"],
    )


class DocumentService:
    """Coordinates submission, updates, crosswalk lookups, rate limits, and caching."""

    def __init__(
        self,
        *,
        repo: DocumentRepository,
        cache_service: ContentCacheService,
        rate_limiter: RateLimitService,
        worker_pool: PipelineWorkerPool,
    ) -> None:
        self._repo = repo
        self._cache = cache_service
        self._rate_limiter = rate_limiter
        self._worker_pool = worker_pool

    async def submit_document(
        self, req: SubmitDocumentRequest
    ) -> tuple[SubmitDocumentResponse, bool]:
        """Submit a document for pipeline processing or return an idempotent replay.

        Returns (SubmitDocumentResponse, is_new_creation).
        """
        content_hash = compute_content_hash(req.content)

        if req.client_doc_ref is not None:
            existing = await self._repo.get_by_client_ref(req.client_doc_ref)
            if existing is not None:
                return self._resolve_existing_client_ref(
                    existing=existing,
                    user_id=req.user_id,
                    title=req.title,
                    content_hash=content_hash,
                    client_doc_ref=req.client_doc_ref,
                )

        cached = await self._cache.get_cached_result(content_hash)
        slot_acquired = False

        if cached is None:
            await self._rate_limiter.acquire_slot(req.user_id)
            slot_acquired = True

        now = utc_now()
        run_id = str(uuid.uuid4())
        version = 1

        if cached is not None:
            status = DocumentStatus.COMPLETED.value
            stages_doc = {
                StageName.PROCESSING.value: build_completed_stage_from_cache(
                    version=version,
                    content_hash=content_hash,
                    result_payload=cached["summary"],
                    now=now,
                ),
                StageName.ENRICHING.value: build_completed_stage_from_cache(
                    version=version,
                    content_hash=content_hash,
                    result_payload=cached["tags"],
                    now=now,
                ),
            }
        else:
            status = DocumentStatus.QUEUED.value
            stages_doc = {
                StageName.PROCESSING.value: build_pending_stage(version, content_hash),
                StageName.ENRICHING.value: build_pending_stage(version, content_hash),
            }

        doc_payload: dict[str, Any] = {
            "user_id": req.user_id,
            "title": req.title,
            "content": req.content,
            "content_hash": content_hash,
            "content_version": version,
            "status": status,
            "active_run_id": run_id,
            "stages": stages_doc,
            "created_at": now,
            "updated_at": now,
        }
        if req.client_doc_ref is not None:
            doc_payload["client_doc_ref"] = req.client_doc_ref

        try:
            created = await self._repo.insert_document(doc_payload)
        except DuplicateClientRefError:
            if slot_acquired:
                await self._rate_limiter.release_slot(req.user_id)
            assert req.client_doc_ref is not None
            existing = await self._repo.get_by_client_ref(req.client_doc_ref)
            if existing is None:
                raise ClientRefConflictError("Concurrent conflict on client_doc_ref")
            return self._resolve_existing_client_ref(
                existing=existing,
                user_id=req.user_id,
                title=req.title,
                content_hash=content_hash,
                client_doc_ref=req.client_doc_ref,
            )
        except Exception:
            if slot_acquired:
                await self._rate_limiter.release_slot(req.user_id)
            raise

        doc_id = str(created["_id"])
        if cached is None:
            await self._worker_pool.enqueue_stage(doc_id, StageName.PROCESSING, version)

        return (
            SubmitDocumentResponse(
                document_id=doc_id,
                user_id=created["user_id"],
                title=created["title"],
                client_doc_ref=created.get("client_doc_ref"),
                status=DocumentStatus(created["status"]),
                content_version=created["content_version"],
                content_hash=created["content_hash"],
                cache_hit=cached is not None,
                idempotent_replay=False,
                created_at=created["created_at"],
            ),
            True,
        )

    @staticmethod
    def _resolve_existing_client_ref(
        *,
        existing: dict[str, Any],
        user_id: str,
        title: str,
        content_hash: str,
        client_doc_ref: str,
    ) -> tuple[SubmitDocumentResponse, bool]:
        if existing["user_id"] != user_id:
            raise ClientRefConflictError(
                f"client_doc_ref '{client_doc_ref}' is already registered"
            )
        if existing["content_hash"] != content_hash or existing["title"] != title:
            raise ClientRefConflictError(
                f"client_doc_ref '{client_doc_ref}' already exists with different content; "
                f"use PATCH /documents/{existing['_id']} to update."
            )
        return (
            SubmitDocumentResponse(
                document_id=str(existing["_id"]),
                user_id=existing["user_id"],
                title=existing["title"],
                client_doc_ref=existing.get("client_doc_ref"),
                status=DocumentStatus(existing["status"]),
                content_version=existing["content_version"],
                content_hash=existing["content_hash"],
                cache_hit=False,
                idempotent_replay=True,
                created_at=existing["created_at"],
            ),
            False,
        )

    async def patch_document(
        self,
        *,
        document_id: str,
        user_id: str,
        req: PatchDocumentRequest,
    ) -> DocumentResponse:
        """Replace content in place, bump content_version, and trigger full reprocessing."""
        new_hash = compute_content_hash(req.content)
        cached = await self._cache.get_cached_result(new_hash)
        new_run_id = str(uuid.uuid4())

        # Retry loop handles the narrow window where a worker transitions status
        # between our metadata read and the atomic CAS update.
        for _ in range(8):
            meta = await self._repo.get_patch_metadata_for_user(document_id, user_id)
            if meta is None:
                raise DocumentNotFoundError(document_id)
            if (
                req.expected_version is not None
                and meta["content_version"] != req.expected_version
            ):
                raise VersionConflictError(req.expected_version, meta["content_version"])

            was_active = meta["status"] in ACTIVE_PIPELINE_STATUSES
            slot_acquired = False

            if cached is None and not was_active:
                await self._rate_limiter.acquire_slot(user_id)
                slot_acquired = True

            try:
                result = await self._repo.atomic_patch_document(
                    document_id=document_id,
                    user_id=user_id,
                    new_content=req.content,
                    new_content_hash=new_hash,
                    new_run_id=new_run_id,
                    expected_version=req.expected_version,
                    require_active_status=None if cached is not None else was_active,
                    cached_result=cached,
                )
            except VersionConflictError:
                if slot_acquired:
                    await self._rate_limiter.release_slot(user_id)
                raise
            except Exception:
                if slot_acquired:
                    await self._rate_limiter.release_slot(user_id)
                raise

            if result is None:
                if slot_acquired:
                    await self._rate_limiter.release_slot(user_id)
                continue

            before_doc, after_doc = result
            if cached is not None and before_doc["status"] in ACTIVE_PIPELINE_STATUSES:
                await self._rate_limiter.release_slot(user_id)
            if cached is None:
                await self._worker_pool.enqueue_stage(
                    str(after_doc["_id"]),
                    StageName.PROCESSING,
                    after_doc["content_version"],
                )
            return serialize_document(after_doc)

        raise VersionConflictError(
            req.expected_version or 0,
            (await self._repo.get_patch_metadata_for_user(document_id, user_id) or {}).get(
                "content_version", 0
            ),
        )

    async def get_document(self, *, document_id: str, user_id: str) -> DocumentResponse:
        doc = await self._repo.get_by_id_for_user(document_id, user_id)
        if doc is None:
            raise DocumentNotFoundError(document_id)
        return serialize_document(doc)

    async def get_document_by_ref(
        self, *, client_doc_ref: str, user_id: str | None
    ) -> DocumentResponse:
        doc = await self._repo.get_by_client_ref(client_doc_ref, user_id=user_id)
        if doc is None:
            raise DocumentNotFoundError(client_doc_ref)
        return serialize_document(doc)

    async def list_user_documents(
        self,
        *,
        user_id: str,
        page: int,
        page_size: int,
        status: DocumentStatus | None,
    ) -> DocumentListResponse:
        docs, total = await self._repo.list_for_user(
            user_id,
            page=page,
            page_size=page_size,
            status=status,
        )
        items = [serialize_document(doc) for doc in docs]
        has_next = (page * page_size) < total
        return DocumentListResponse(
            items=items,
            page=page,
            page_size=page_size,
            total=total,
            has_next=has_next,
        )
