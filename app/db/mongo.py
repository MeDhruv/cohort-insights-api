"""MongoDB connection management and index initialization."""

from __future__ import annotations

import logging
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection, AsyncIOMotorDatabase
from pymongo import ASCENDING, DESCENDING, IndexModel

logger = logging.getLogger(__name__)

DOCUMENTS_COLLECTION = "documents"


def build_document_indexes() -> list[IndexModel]:
    """Define all MongoDB indexes required by query and uniqueness guarantees."""
    return [
        # Listing a user's documents newest-first (GET /users/{user_id}/documents)
        IndexModel(
            [("user_id", ASCENDING), ("created_at", DESCENDING), ("_id", DESCENDING)],
            name="ix_user_created_desc",
        ),
        # Listing filtered by status AND counting active jobs in Redis-fallback mode
        IndexModel(
            [
                ("user_id", ASCENDING),
                ("status", ASCENDING),
                ("created_at", DESCENDING),
                ("_id", DESCENDING),
            ],
            name="ix_user_status_created_desc",
        ),
        # Crosswalk lookup (GET /documents/by-ref/{client_doc_ref}); unique when non-null string
        IndexModel(
            [("client_doc_ref", ASCENDING)],
            name="uq_client_doc_ref",
            unique=True,
            partialFilterExpression={"client_doc_ref": {"$type": "string"}},
        ),
        # Content hash lookup for diagnostics/analytics
        IndexModel(
            [("content_hash", ASCENDING)],
            name="ix_content_hash",
        ),
        # Pipeline sweeper / recovery queries
        IndexModel(
            [("status", ASCENDING), ("updated_at", ASCENDING)],
            name="ix_status_updated_at",
        ),
    ]


class MongoManager:
    """Manages AsyncIOMotorClient lifecycle and exposes typed collections."""

    def __init__(self, uri: str, db_name: str) -> None:
        self._client: AsyncIOMotorClient[dict[str, Any]] = AsyncIOMotorClient(
            uri,
            serverSelectionTimeoutMS=2000,
        )
        self._db: AsyncIOMotorDatabase[dict[str, Any]] = self._client[db_name]

    @property
    def db(self) -> AsyncIOMotorDatabase[dict[str, Any]]:
        return self._db

    @property
    def documents(self) -> AsyncIOMotorCollection[dict[str, Any]]:
        return self._db[DOCUMENTS_COLLECTION]

    async def ensure_indexes(self) -> None:
        """Create required indexes idempotently on startup."""
        indexes = build_document_indexes()
        created = await self.documents.create_indexes(indexes)
        logger.info("MongoDB indexes ensured", extra={"indexes": created})

    async def ping(self) -> bool:
        """Check MongoDB reachability."""
        await self._db.command("ping")
        return True

    async def close(self) -> None:
        self._client.close()
