"""Pytest fixtures providing fast-running FastAPI app and httpx.AsyncClient."""

from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator, Callable

import httpx
import pytest

from app.config import Settings
from app.main import create_app
from tests.fakes import FakeMongoManager, FakeRedisManager


def make_test_settings(**overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "app_env": "test",
        "log_level": "WARNING",
        "partner_api_key": "test-partner-key",
        "worker_concurrency": 3,
        "sweeper_interval_seconds": 0.5,
        "stage1_min_seconds": 0.01,
        "stage1_max_seconds": 0.02,
        "stage1_failure_prob": 0.0,
        "stage2_min_seconds": 0.01,
        "stage2_max_seconds": 0.02,
        "stage2_failure_prob": 0.0,
        "max_stage_retries": 2,
        "retry_base_delay_seconds": 0.01,
        "retry_max_delay_seconds": 0.02,
        "rate_limit_max_active_jobs": 3,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@pytest.fixture
def fake_mongo() -> FakeMongoManager:
    return FakeMongoManager()


@pytest.fixture
def fake_redis() -> FakeRedisManager:
    return FakeRedisManager()


@pytest.fixture
async def app_factory(
    fake_mongo: FakeMongoManager,
    fake_redis: FakeRedisManager,
) -> AsyncIterator[Callable[..., tuple[Any, httpx.AsyncClient]]]:
    cleanups: list[Any] = []

    async def _create(**setting_overrides: Any) -> tuple[Any, httpx.AsyncClient]:
        settings = make_test_settings(**setting_overrides)
        app = create_app(
            settings=settings,
            mongo_manager=fake_mongo,
            redis_manager=fake_redis,
        )
        lifespan_cm = app.router.lifespan_context(app)
        await lifespan_cm.__aenter__()
        transport = httpx.ASGITransport(app=app)
        client = httpx.AsyncClient(transport=transport, base_url="http://testserver")
        cleanups.append((client, lifespan_cm))
        return app, client

    yield _create

    for client, lifespan_cm in reversed(cleanups):
        await client.aclose()
        await lifespan_cm.__aexit__(None, None, None)


@pytest.fixture
async def api_client(
    app_factory: Callable[..., Any],
) -> AsyncIterator[tuple[Any, httpx.AsyncClient]]:
    app, client = await app_factory()
    yield app, client


async def poll_until_terminal(
    client: httpx.AsyncClient,
    document_id: str,
    user_id: str,
    timeout_seconds: float = 3.0,
) -> dict[str, Any]:
    """Poll GET /documents/{id} until status reaches completed or failed."""
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while asyncio.get_running_loop().time() < deadline:
        resp = await client.get(
            f"/documents/{document_id}",
            headers={"X-User-Id": user_id},
        )
        assert resp.status_code == 200
        body = resp.json()
        if body["status"] in ("completed", "failed"):
            return body
        await asyncio.sleep(0.01)
    raise AssertionError(f"Document {document_id} did not reach terminal state in time")
