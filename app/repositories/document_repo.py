"""MongoDB persistence and atomic CAS operations for documents."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from pymongo import DESCENDING, ReturnDocument
from pymongo.errors import DuplicateKeyError

from app.models.domain import (
    ACTIVE_PIPELINE_STATUSES,
    DocumentStatus,
    StageName,
    StageStatus,
    build_completed_stage_from_cache,
    build_pending_stage,
    utc_now,
)


class DuplicateClientRefError(Exception):
    """Raised when inserting a document violates uq_client_doc_ref."""


class VersionConflictError(Exception):
    """Raised when an optimistic concurrency expected_version check fails."""

    def __init__(self, expected_version: int, actual_version: int) -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"Version conflict: expected content_version={expected_version}, actual={actual_version}"
        )


def parse_object_id(document_id: str) -> ObjectId | None:
    """Safely parse a hex string into ObjectId without raising InvalidId."""
    if not ObjectId.is_valid(document_id):
        return None
    return ObjectId(document_id)


class DocumentRepository:
    """Encapsulates all MongoDB reads, writes, and CAS state transitions."""

    def __init__(self, collection: Any) -> None:
        self._col = collection

    async def insert_document(self, doc: dict[str, Any]) -> dict[str, Any]:
        """Insert a new document, translating duplicate client_doc_ref errors."""
        try:
            result = await self._col.insert_one(doc)
        except DuplicateKeyError as exc:
            raise DuplicateClientRefError from exc
        created = dict(doc)
        created["_id"] = result.inserted_id
        return created

    async def get_by_id_for_user(
        self, document_id: str, user_id: str
    ) -> dict[str, Any] | None:
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        return await self._col.find_one({"_id": oid, "user_id": user_id})

    async def get_by_client_ref(
        self, client_doc_ref: str, user_id: str | None = None
    ) -> dict[str, Any] | None:
        """Resolve a document via the uq_client_doc_ref index, optionally scoped by owner."""
        query: dict[str, Any] = {"client_doc_ref": client_doc_ref}
        if user_id is not None:
            query["user_id"] = user_id
        return await self._col.find_one(query)

    async def list_for_user(
        self,
        user_id: str,
        *,
        page: int,
        page_size: int,
        status: DocumentStatus | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        query: dict[str, Any] = {"user_id": user_id}
        if status is not None:
            query["status"] = status.value

        total = await self._col.count_documents(query)
        skip = (page - 1) * page_size
        cursor = (
            self._col.find(query)
            .sort([("created_at", DESCENDING), ("_id", DESCENDING)])
            .skip(skip)
            .limit(page_size)
        )
        items = await cursor.to_list(length=page_size)
        return items, total

    async def count_active_for_user(self, user_id: str) -> int:
        """Count active pipeline documents using ix_user_status_created_desc."""
        return await self._col.count_documents(
            {"user_id": user_id, "status": {"$in": list(ACTIVE_PIPELINE_STATUSES)}}
        )

    async def get_patch_metadata_for_user(
        self, document_id: str, user_id: str
    ) -> dict[str, Any] | None:
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        return await self._col.find_one(
            {"_id": oid, "user_id": user_id},
            projection={"status": 1, "content_version": 1, "user_id": 1},
        )

    async def atomic_patch_document(
        self,
        *,
        document_id: str,
        user_id: str,
        new_content: str,
        new_content_hash: str,
        new_run_id: str,
        expected_version: int | None,
        require_active_status: bool | None,
        cached_result: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Atomically apply a PATCH in place, returning (before_doc, after_doc).

        Uses ReturnDocument.BEFORE to accurately determine whether the document was
        previously active (holding a rate-limit slot) or terminal, and then fetches
        or derives the updated state consistently.
        """
        oid = parse_object_id(document_id)
        if oid is None:
            return None

        meta = await self.get_patch_metadata_for_user(document_id, user_id)
        if meta is None:
            return None
        if expected_version is not None and meta["content_version"] != expected_version:
            raise VersionConflictError(expected_version, meta["content_version"])

        now = utc_now()
        new_version = meta["content_version"] + 1

        query: dict[str, Any] = {
            "_id": oid,
            "user_id": user_id,
            "content_version": meta["content_version"],
        }
        if require_active_status is True:
            query["status"] = {"$in": list(ACTIVE_PIPELINE_STATUSES)}
        elif require_active_status is False:
            query["status"] = {"$nin": list(ACTIVE_PIPELINE_STATUSES)}

        if cached_result is not None:
            target_status = DocumentStatus.COMPLETED.value
            stages_doc = {
                StageName.PROCESSING.value: build_completed_stage_from_cache(
                    version=new_version,
                    content_hash=new_content_hash,
                    result_payload=cached_result["summary"],
                    now=now,
                ),
                StageName.ENRICHING.value: build_completed_stage_from_cache(
                    version=new_version,
                    content_hash=new_content_hash,
                    result_payload=cached_result["tags"],
                    now=now,
                ),
            }
        else:
            target_status = DocumentStatus.QUEUED.value
            stages_doc = {
                StageName.PROCESSING.value: build_pending_stage(new_version, new_content_hash),
                StageName.ENRICHING.value: build_pending_stage(new_version, new_content_hash),
            }

        before_doc = await self._col.find_one_and_update(
            query,
            {
                "$set": {
                    "content": new_content,
                    "content_hash": new_content_hash,
                    "content_version": new_version,
                    "status": target_status,
                    "active_run_id": new_run_id,
                    "stages": stages_doc,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.BEFORE,
        )
        if before_doc is None:
            return None

        after_doc = await self._col.find_one({"_id": oid, "user_id": user_id})
        if after_doc is None:
            return None
        return before_doc, after_doc

    async def claim_stage_processing(
        self, document_id: str, expected_version: int | None = None
    ) -> dict[str, Any] | None:
        """Atomically claim stage 1 (processing) so only one worker executes it."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        query: dict[str, Any] = {
            "_id": oid,
            "status": DocumentStatus.QUEUED.value,
            "stages.processing.status": StageStatus.PENDING.value,
        }
        if expected_version is not None:
            query["content_version"] = expected_version

        return await self._col.find_one_and_update(
            query,
            {
                "$set": {
                    "status": DocumentStatus.PROCESSING.value,
                    "stages.processing.status": StageStatus.RUNNING.value,
                    "stages.processing.started_at": now,
                    "stages.processing.error": None,
                    "updated_at": now,
                },
                "$inc": {"stages.processing.attempts": 1},
            },
            return_document=ReturnDocument.AFTER,
        )

    async def complete_stage_processing(
        self,
        *,
        document_id: str,
        content_version: int,
        content_hash: str,
        active_run_id: str,
        summary_text: str,
    ) -> dict[str, Any] | None:
        """CAS-fenced write for stage 1 completion. Fails cleanly if superseded by PATCH."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        return await self._col.find_one_and_update(
            {
                "_id": oid,
                "content_version": content_version,
                "content_hash": content_hash,
                "active_run_id": active_run_id,
                "status": DocumentStatus.PROCESSING.value,
                "stages.processing.status": StageStatus.RUNNING.value,
                "stages.processing.version": content_version,
            },
            {
                "$set": {
                    "status": DocumentStatus.ENRICHING.value,
                    "stages.processing.status": StageStatus.COMPLETED.value,
                    "stages.processing.completed_at": now,
                    "stages.processing.error": None,
                    "stages.processing.result": {
                        "text": summary_text,
                        "content_version": content_version,
                        "content_hash": content_hash,
                        "produced_at": now,
                    },
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )

    async def claim_stage_enriching(
        self, document_id: str, expected_version: int | None = None
    ) -> dict[str, Any] | None:
        """Atomically claim stage 2 (enriching), verifying stage 1 completed for same version."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        query: dict[str, Any] = {
            "_id": oid,
            "status": DocumentStatus.ENRICHING.value,
            "stages.processing.status": StageStatus.COMPLETED.value,
            "stages.enriching.status": StageStatus.PENDING.value,
        }
        if expected_version is not None:
            query["content_version"] = expected_version
            query["stages.processing.result.content_version"] = expected_version

        return await self._col.find_one_and_update(
            query,
            {
                "$set": {
                    "stages.enriching.status": StageStatus.RUNNING.value,
                    "stages.enriching.started_at": now,
                    "stages.enriching.error": None,
                    "updated_at": now,
                },
                "$inc": {"stages.enriching.attempts": 1},
            },
            return_document=ReturnDocument.AFTER,
        )

    async def complete_stage_enriching(
        self,
        *,
        document_id: str,
        content_version: int,
        content_hash: str,
        active_run_id: str,
        tags: list[str],
    ) -> dict[str, Any] | None:
        """CAS-fenced write for stage 2 completion. Verifies stage 1 version still matches."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        return await self._col.find_one_and_update(
            {
                "_id": oid,
                "content_version": content_version,
                "content_hash": content_hash,
                "active_run_id": active_run_id,
                "status": DocumentStatus.ENRICHING.value,
                "stages.processing.status": StageStatus.COMPLETED.value,
                "stages.processing.result.content_version": content_version,
                "stages.processing.result.content_hash": content_hash,
                "stages.enriching.status": StageStatus.RUNNING.value,
                "stages.enriching.version": content_version,
            },
            {
                "$set": {
                    "status": DocumentStatus.COMPLETED.value,
                    "stages.enriching.status": StageStatus.COMPLETED.value,
                    "stages.enriching.completed_at": now,
                    "stages.enriching.error": None,
                    "stages.enriching.result": {
                        "items": tags,
                        "content_version": content_version,
                        "content_hash": content_hash,
                        "produced_at": now,
                    },
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )

    async def mark_stage_retry_attempt(
        self,
        *,
        document_id: str,
        stage_name: StageName,
        content_version: int,
        active_run_id: str,
        error_code: str,
        error_message: str,
    ) -> dict[str, Any] | None:
        """Record transient stage failure details and increment attempts for retry."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        stage_key = stage_name.value
        return await self._col.find_one_and_update(
            {
                "_id": oid,
                "content_version": content_version,
                "active_run_id": active_run_id,
                f"stages.{stage_key}.status": StageStatus.RUNNING.value,
                f"stages.{stage_key}.version": content_version,
            },
            {
                "$set": {
                    f"stages.{stage_key}.error": {
                        "code": error_code,
                        "message": error_message,
                        "failed_at": now,
                    },
                    "updated_at": now,
                },
                "$inc": {f"stages.{stage_key}.attempts": 1},
            },
            return_document=ReturnDocument.AFTER,
        )

    async def fail_stage_permanently(
        self,
        *,
        document_id: str,
        stage_name: StageName,
        content_version: int,
        active_run_id: str,
        error_code: str,
        error_message: str,
    ) -> dict[str, Any] | None:
        """CAS-fenced permanent stage failure. Preserves prior stage partial progress."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        now = utc_now()
        stage_key = stage_name.value
        return await self._col.find_one_and_update(
            {
                "_id": oid,
                "content_version": content_version,
                "active_run_id": active_run_id,
                "status": {"$in": list(ACTIVE_PIPELINE_STATUSES)},
                f"stages.{stage_key}.status": StageStatus.RUNNING.value,
                f"stages.{stage_key}.version": content_version,
            },
            {
                "$set": {
                    "status": DocumentStatus.FAILED.value,
                    f"stages.{stage_key}.status": StageStatus.FAILED.value,
                    f"stages.{stage_key}.completed_at": now,
                    f"stages.{stage_key}.error": {
                        "code": error_code,
                        "message": error_message,
                        "failed_at": now,
                    },
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )

    async def find_pending_or_stale_jobs(
        self, *, stale_lock_seconds: float, limit: int = 50
    ) -> list[dict[str, Any]]:
        """Find queued/pending-enriching jobs or stale running locks for recovery."""
        cutoff = utc_now() - timedelta(seconds=stale_lock_seconds)
        # First recover any stale running locks back to pending
        await self._col.update_many(
            {
                "status": DocumentStatus.PROCESSING.value,
                "stages.processing.status": StageStatus.RUNNING.value,
                "stages.processing.started_at": {"$lt": cutoff},
            },
            {
                "$set": {
                    "status": DocumentStatus.QUEUED.value,
                    "stages.processing.status": StageStatus.PENDING.value,
                    "updated_at": utc_now(),
                }
            },
        )
        await self._col.update_many(
            {
                "status": DocumentStatus.ENRICHING.value,
                "stages.enriching.status": StageStatus.RUNNING.value,
                "stages.enriching.started_at": {"$lt": cutoff},
            },
            {
                "$set": {
                    "stages.enriching.status": StageStatus.PENDING.value,
                    "updated_at": utc_now(),
                }
            },
        )

        cursor = self._col.find(
            {
                "$or": [
                    {
                        "status": DocumentStatus.QUEUED.value,
                        "stages.processing.status": StageStatus.PENDING.value,
                    },
                    {
                        "status": DocumentStatus.ENRICHING.value,
                        "stages.enriching.status": StageStatus.PENDING.value,
                    },
                ]
            }
        ).limit(limit)
        return await cursor.to_list(length=limit)
