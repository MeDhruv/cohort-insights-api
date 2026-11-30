"""Integration tests for staleness prevention, in-flight PATCH races, and optimistic concurrency."""

from __future__ import annotations

import asyncio
from typing import Any

from app.models.domain import compute_content_hash
from tests.conftest import poll_until_terminal


async def test_patch_clears_old_results_atomically_and_reprocesses_from_scratch(
    app_factory: Any,
) -> None:
    app, client = await app_factory(
        stage1_min_seconds=0.05,
        stage1_max_seconds=0.06,
        stage2_min_seconds=0.05,
        stage2_max_seconds=0.06,
    )

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Cohort Metrics",
            "content": "Alpha retention baseline was low in January.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    v1_done = await poll_until_terminal(client, doc_id, "alice")
    assert v1_done["content_version"] == 1
    assert "Alpha" in v1_done["summary"]["text"]
    assert "alpha" in v1_done["tags"]["items"]

    # PATCH with brand new content
    patch_resp = await client.patch(
        f"/documents/{doc_id}",
        headers={"X-User-Id": "alice"},
        json={"content": "Zeta conversion skyrocketed during November launch."},
    )
    assert patch_resp.status_code == 200
    patched = patch_resp.json()

    # Immediately after PATCH, v1 summary/tags are not served as current or mixed
    assert patched["content_version"] == 2
    assert patched["status"] in ("queued", "processing")
    assert patched["summary"] is None
    assert patched["tags"] is None
    assert patched["freshness"]["is_current"] is False
    assert patched["freshness"]["is_stale"] is True

    # Poll repeatedly mid-reprocessing to verify no mixed-version observation is ever possible
    saw_enriching_without_tags = False
    for _ in range(50):
        poll = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
        assert poll.status_code == 200
        body = poll.json()
        if body["summary"] is not None:
            assert body["summary"]["content_version"] == 2
            assert body["summary"]["content_hash"] == body["content_hash"]
            assert "Zeta" in body["summary"]["text"]
        if body["status"] == "enriching":
            saw_enriching_without_tags = True
            assert body["tags"] is None
            assert body["freshness"]["is_current"] is False
        if body["tags"] is not None:
            assert body["tags"]["content_version"] == 2
            assert body["summary"] is not None
            assert body["summary"]["content_version"] == 2
        if body["status"] == "completed":
            break
        await asyncio.sleep(0.01)

    assert body["status"] == "completed"
    assert body["content_version"] == 2
    assert "Zeta" in body["summary"]["text"]
    assert "zeta" in body["tags"]["items"]
    assert "alpha" not in body["tags"]["items"]
    assert body["freshness"]["is_current"] is True
    assert saw_enriching_without_tags or body["status"] == "completed"


async def test_inflight_worker_racing_patch_is_fenced_out_by_cas(app_factory: Any) -> None:
    """Simulate a slow v1 worker completing AFTER a PATCH already bumped the doc to v2."""
    app, client = await app_factory()
    await app.state.worker_pool.stop()

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Race Doc",
            "content": "Original v1 content.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    repo = app.state.document_repo
    # Worker claims v1 stage 1
    claimed_v1 = await repo.claim_stage_processing(doc_id, expected_version=1)
    assert claimed_v1 is not None
    v1_run_id = claimed_v1["active_run_id"]
    v1_hash = claimed_v1["content_hash"]

    # While v1 worker is "sleeping", user sends PATCH -> v2!
    patch_resp = await client.patch(
        f"/documents/{doc_id}",
        headers={"X-User-Id": "alice"},
        json={"content": "Updated v2 content."},
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["content_version"] == 2
    assert patch_resp.json()["status"] == "queued"

    # Now the stale v1 worker tries to commit its stage-1 summary -> MUST be rejected!
    fenced_result = await repo.complete_stage_processing(
        document_id=doc_id,
        content_version=1,
        content_hash=v1_hash,
        active_run_id=v1_run_id,
        summary_text="Stale v1 summary that must never land",
    )
    assert fenced_result is None

    # Verify v2 state is completely intact and uncorrupted
    after = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert after.status_code == 200
    body = after.json()
    assert body["content_version"] == 2
    assert body["status"] == "queued"
    assert body["summary"] is None
    assert body["tags"] is None

    # Start worker pool and confirm v2 completes cleanly
    await app.state.worker_pool.start()
    v2_done = await poll_until_terminal(client, doc_id, "alice")
    assert v2_done["status"] == "completed"
    assert v2_done["content_version"] == 2
    assert "Updated v2 content" in v2_done["summary"]["text"]


async def test_read_projection_rejects_mismatched_provenance_even_if_storage_corrupted(
    api_client: Any,
) -> None:
    app, client = api_client

    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Integrity", "content": "Version one text."},
    )
    doc_id = resp.json()["document_id"]
    done = await poll_until_terminal(client, doc_id, "alice")
    assert done["status"] == "completed"

    # Simulate hypothetical storage anomaly where doc content_version bumped without clearing result
    from bson import ObjectId

    await app.state.mongo_manager.documents.find_one_and_update(
        {"_id": ObjectId(doc_id)},
        {
            "$set": {
                "content": "Version two text.",
                "content_version": 2,
                "content_hash": compute_content_hash("Version two text."),
            }
        },
    )

    polled = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert polled.status_code == 200
    body = polled.json()
    assert body["summary"] is None
    assert body["tags"] is None
    assert body["freshness"]["is_current"] is False
    assert body["freshness"]["is_stale"] is True
    assert body["freshness"]["reason"] == "version_mismatch"
    assert body["freshness"]["summary_version"] == 1
    assert body["freshness"]["current_content_version"] == 2


async def test_optimistic_concurrency_when_two_patches_race(api_client: Any) -> None:
    _, client = api_client

    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "OCC", "content": "Initial content v1."},
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]
    await poll_until_terminal(client, doc_id, "alice")

    # Two concurrent PATCHes both claiming expected_version=1
    r1, r2 = await asyncio.gather(
        client.patch(
            f"/documents/{doc_id}",
            headers={"X-User-Id": "alice"},
            json={"content": "Competing update A", "expected_version": 1},
        ),
        client.patch(
            f"/documents/{doc_id}",
            headers={"X-User-Id": "alice"},
            json={"content": "Competing update B", "expected_version": 1},
        ),
    )

    statuses = sorted([r1.status_code, r2.status_code])
    assert statuses == [200, 409]
    winner = r1 if r1.status_code == 200 else r2
    assert winner.json()["content_version"] == 2
