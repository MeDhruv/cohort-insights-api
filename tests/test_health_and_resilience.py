"""Integration tests for /health and graceful degradation during Redis/Mongo outages."""

from __future__ import annotations

from typing import Any

from tests.conftest import poll_until_terminal


async def test_health_endpoint_states(api_client: Any) -> None:
    app, client = api_client

    ok_resp = await client.get("/health")
    assert ok_resp.status_code == 200
    assert ok_resp.json()["status"] == "ok"
    assert ok_resp.json()["mongo"]["status"] == "up"
    assert ok_resp.json()["redis"]["status"] == "up"

    # Redis outage -> degraded (still 200 because API degrades gracefully)
    app.state.redis_manager.client.fail_commands = True
    degraded_resp = await client.get("/health")
    assert degraded_resp.status_code == 200
    assert degraded_resp.json()["status"] == "degraded"
    assert degraded_resp.json()["redis"]["status"] == "down"

    # Mongo outage -> unhealthy (503)
    app.state.mongo_manager.fail_ping = True
    unhealthy_resp = await client.get("/health")
    assert unhealthy_resp.status_code == 503
    assert unhealthy_resp.json()["status"] == "unhealthy"
    assert unhealthy_resp.json()["mongo"]["status"] == "down"


async def test_graceful_degradation_when_redis_is_unavailable(app_factory: Any) -> None:
    app, client = await app_factory(rate_limit_max_active_jobs=2)

    # Simulate total Redis outage
    app.state.redis_manager.client.fail_commands = True
    await app.state.worker_pool.stop()

    # Submissions still succeed and fall back to MongoDB for active job counting
    r1 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Fallback 1", "content": "First degraded doc."},
    )
    r2 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Fallback 2", "content": "Second degraded doc."},
    )
    assert r1.status_code == 201
    assert r2.status_code == 201

    # Third concurrent active submission STILL enforces limit 2 via MongoDB fallback!
    r3 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Fallback 3", "content": "Third exceeds limit."},
    )
    assert r3.status_code == 429

    # Pipeline still completes end-to-end even while Redis cache writes fail gracefully
    await app.state.worker_pool.start()
    done1 = await poll_until_terminal(client, r1.json()["document_id"], "alice")
    done2 = await poll_until_terminal(client, r2.json()["document_id"], "alice")
    assert done1["status"] == "completed"
    assert done2["status"] == "completed"
