"""FastAPI application entrypoint and lifespan wiring."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI

from app.api.routes_documents import router as documents_router
from app.api.routes_health import router as health_router
from app.api.routes_users import router as users_router
from app.config import Settings, get_settings
from app.db.mongo import MongoManager
from app.db.redis_client import RedisManager
from app.logging_config import configure_logging
from app.repositories.document_repo import DocumentRepository
from app.services.cache_service import ContentCacheService
from app.services.document_service import DocumentService
from app.services.pipeline_worker import PipelineWorkerPool
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)


def create_app(
    *,
    settings: Settings | None = None,
    mongo_manager: Any | None = None,
    redis_manager: Any | None = None,
) -> FastAPI:
    """Build and configure the FastAPI application with injectable backends for testing."""
    app_settings = settings or get_settings()
    configure_logging(app_settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        owns_mongo = mongo_manager is None
        owns_redis = redis_manager is None

        active_mongo = mongo_manager or MongoManager(
            app_settings.mongodb_uri, app_settings.mongodb_db_name
        )
        active_redis = redis_manager or RedisManager(
            app_settings.redis_url,
            socket_timeout_seconds=app_settings.redis_socket_timeout_seconds,
        )

        await active_mongo.ensure_indexes()

        repo = DocumentRepository(active_mongo.documents)
        cache_service = ContentCacheService(
            active_redis.client,
            ttl_seconds=app_settings.content_cache_ttl_seconds,
        )
        rate_limiter = RateLimitService(
            redis_client=active_redis.client,
            repo=repo,
            max_active_jobs=app_settings.rate_limit_max_active_jobs,
            key_ttl_seconds=app_settings.rate_limit_key_ttl_seconds,
        )
        worker_pool = PipelineWorkerPool(
            settings=app_settings,
            repo=repo,
            cache_service=cache_service,
            rate_limiter=rate_limiter,
        )
        document_service = DocumentService(
            repo=repo,
            cache_service=cache_service,
            rate_limiter=rate_limiter,
            worker_pool=worker_pool,
        )

        app.state.settings = app_settings
        app.state.mongo_manager = active_mongo
        app.state.redis_manager = active_redis
        app.state.document_repo = repo
        app.state.cache_service = cache_service
        app.state.rate_limiter = rate_limiter
        app.state.worker_pool = worker_pool
        app.state.document_service = document_service

        await worker_pool.start()
        logger.info("Application startup complete", extra={"env": app_settings.app_env})
        try:
            yield
        finally:
            await worker_pool.stop()
            if owns_redis:
                await active_redis.close()
            if owns_mongo:
                await active_mongo.close()
            logger.info("Application shutdown complete")

    app = FastAPI(
        title=app_settings.app_name,
        version="1.0.0",
        lifespan=lifespan,
    )
    app.include_router(health_router)
    app.include_router(documents_router)
    app.include_router(users_router)
    return app


app = create_app()
