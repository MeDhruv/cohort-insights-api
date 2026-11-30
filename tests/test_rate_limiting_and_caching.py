"""Integration tests for Redis per-user rate limiting and content-based caching."""

from __future__ import annotations

from typing import Any

from app.models.domain import StageName
from tests.conftest import poll_until_terminal


async def test_rate_limit_counts_all_active_pipeline_stages_and_releases_on_completion(
    app_factory: Any,
) -> None:
    app, client = await app_factory(rate_limit_max_active_jobs=3)
    await app.state.worker_pool.stop()

    repo = app.state.document_repo
    created_ids: list[str] = []
    for idx in range(3):
        resp = await client.post(
            "/documents",
            json={
                "user_id": "alice",
                "title": f"Active {idx}",
                "content": f"Unique content for active job {idx}.",
            },
        )
        assert resp.status_code == 201
        created_ids.append(resp.json()["document_id"])

    # Move doc 0 -> processing, doc 1 -> enriching, doc 2 stays queued
    d0 = await repo.claim_stage_processing(created_ids[0], 1)
    assert d0 is not None
    d1_claimed = await repo.claim_stage_processing(created_ids[1], 1)
    assert d1_claimed is not None
    await repo.complete_stage_processing(
        document_id=created_ids[1],
        content_version=1,
        content_hash=d1_claimed["content_hash"],
        active_run_id=d1_claimed["active_run_id"],
        summary_text="Stage 1 summary",
    )
    # Now alice has 1 in processing, 1 in enriching, 1 in queued = 3 active jobs!
    fourth = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Over Limit",
            "content": "Fourth job must be rejected with 429.",
        },
    )
    assert fourth.status_code == 429

    # Another user bob is unaffected
    bob_resp = await client.post(
        "/documents",
        json={
            "user_id": "bob",
            "title": "Bob Job",
            "content": "Bob has his own rate limit bucket.",
        },
    )
    assert bob_resp.status_code == 201

    # PATCHing an already-active document for alice does NOT double-count her active slots
    patch_active = await client.patch(
        f"/documents/{created_ids[2]}",
        headers={"X-User-Id": "alice"},
        json={"content": "Updated content while still queued."},
    )
    assert patch_active.status_code == 200

    # Simulate the in-flight worker finishing stage 1 on doc 0, then drain all active jobs
    await repo.complete_stage_processing(
        document_id=created_ids[0],
        content_version=1,
        content_hash=d0["content_hash"],
        active_run_id=d0["active_run_id"],
        summary_text="Stage 1 summary for doc 0",
    )
    await app.state.worker_pool.enqueue_stage(created_ids[0], StageName.ENRICHING, 1)
    await app.state.worker_pool.enqueue_stage(created_ids[1], StageName.ENRICHING, 1)
    await app.state.worker_pool.start()
    for doc_id in created_ids:
        await poll_until_terminal(client, doc_id, "alice")

    # Once completed, alice can submit again
    after_done = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Post Drain",
            "content": "Slot was released upon completion.",
        },
    )
    assert after_done.status_code == 201


async def test_content_cache_keyed_by_content_survives_patch_without_leakage(
    api_client: Any,
) -> None:
    _, client = api_client

    content_a = "Cohort A revenue grew 25 percent after onboarding redesign."
    content_b = "Cohort B churn dropped sharply following pricing update."

    # 1. Submit content A and wait for completion (populates content cache)
    r1 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Doc 1", "content": content_a},
    )
    assert r1.status_code == 201
    assert r1.json()["cache_hit"] is False
    doc1_id = r1.json()["document_id"]
    await poll_until_terminal(client, doc1_id, "alice")

    # 2. Submit identical content A in a new document -> immediate cache hit!
    r2 = await client.post(
        "/documents",
        json={"user_id": "bob", "title": "Doc 2", "content": content_a},
    )
    assert r2.status_code == 201
    assert r2.json()["cache_hit"] is True
    assert r2.json()["status"] == "completed"

    # 3. PATCH Doc 1 from content A -> content B: MUST NOT hit content A's cache!
    patch_to_b = await client.patch(
        f"/documents/{doc1_id}",
        headers={"X-User-Id": "alice"},
        json={"content": content_b},
    )
    assert patch_to_b.status_code == 200
    assert patch_to_b.json()["content_version"] == 2
    assert patch_to_b.json()["status"] != "completed"
    assert patch_to_b.json()["summary"] is None

    done_b = await poll_until_terminal(client, doc1_id, "alice")
    assert done_b["status"] == "completed"
    assert "Cohort B" in done_b["summary"]["text"]
    assert "Cohort A" not in done_b["summary"]["text"]

    # 4. PATCH Doc 1 back to content A -> hits cache for content A with content_version=3!
    patch_back_to_a = await client.patch(
        f"/documents/{doc1_id}",
        headers={"X-User-Id": "alice"},
        json={"content": content_a},
    )
    assert patch_back_to_a.status_code == 200
    body_back = patch_back_to_a.json()
    assert body_back["status"] == "completed"
    assert body_back["content_version"] == 3
    assert body_back["summary"]["content_version"] == 3
    assert body_back["tags"]["content_version"] == 3
    assert "Cohort A" in body_back["summary"]["text"]
    assert body_back["freshness"]["is_current"] is True
