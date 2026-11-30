"""Integration tests for input validation, HTTP codes, ownership, and listing."""

from __future__ import annotations

import asyncio
from typing import Any

from tests.conftest import poll_until_terminal


async def test_input_validation_beyond_pydantic_defaults(api_client: Any) -> None:
    _, client = api_client

    # Whitespace-only title/content rejected
    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "   ", "content": "valid content"},
    )
    assert resp.status_code == 422

    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Valid", "content": "\n\t  "},
    )
    assert resp.status_code == 422

    # Control characters rejected
    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Valid", "content": "bad\x00text"},
    )
    assert resp.status_code == 422

    # Invalid user_id / NoSQL operator rejected
    resp = await client.post(
        "/documents",
        json={"user_id": "$gt", "title": "Valid", "content": "hello"},
    )
    assert resp.status_code == 422

    # Empty client_doc_ref rejected
    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Valid", "content": "hello", "client_doc_ref": "  "},
    )
    assert resp.status_code == 422

    # Unknown extra fields rejected
    resp = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Valid", "content": "hello", "admin": True},
    )
    assert resp.status_code == 422


async def test_ownership_opacity_and_auth_enforcement(api_client: Any) -> None:
    _, client = api_client

    create_resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Alice Private Cohort",
            "content": "Retention improved by 14 percent in Q4.",
            "client_doc_ref": "cms-alice-1",
        },
    )
    assert create_resp.status_code == 201
    doc_id = create_resp.json()["document_id"]

    # Missing X-User-Id must fail with 401 (never open lookup)
    assert (await client.get(f"/documents/{doc_id}")).status_code == 401
    assert (await client.patch(f"/documents/{doc_id}", json={"content": "x"})).status_code == 401
    assert (await client.get("/users/alice/documents")).status_code == 401
    assert (await client.get("/documents/by-ref/cms-alice-1")).status_code == 401

    # Non-owner gets 404 indistinguishable from nonexistent document
    other_get = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "bob"})
    missing_get = await client.get(
        "/documents/507f1f77bcf86cd799439011", headers={"X-User-Id": "bob"}
    )
    malformed_get = await client.get("/documents/not-an-objectid", headers={"X-User-Id": "bob"})
    assert other_get.status_code == 404
    assert missing_get.status_code == 404
    assert malformed_get.status_code == 404
    assert other_get.json() == missing_get.json() == malformed_get.json()

    # Non-owner cannot PATCH or list Alice's documents
    other_patch = await client.patch(
        f"/documents/{doc_id}",
        headers={"X-User-Id": "bob"},
        json={"content": "Tampered content"},
    )
    assert other_patch.status_code == 404

    other_list = await client.get("/users/alice/documents", headers={"X-User-Id": "bob"})
    assert other_list.status_code == 404

    # Mismatched X-User-Id on POST is rejected
    mismatched_post = await client.post(
        "/documents",
        headers={"X-User-Id": "bob"},
        json={"user_id": "alice", "title": "Spoof", "content": "spoofed"},
    )
    assert mismatched_post.status_code == 403


async def test_list_user_documents_newest_first_paginated_and_filtered(
    app_factory: Any,
) -> None:
    _, client = await app_factory(rate_limit_max_active_jobs=10)

    created_ids: list[str] = []
    for idx in range(5):
        resp = await client.post(
            "/documents",
            json={
                "user_id": "alice",
                "title": f"Doc {idx}",
                "content": f"Cohort report number {idx} with retention metrics.",
            },
        )
        assert resp.status_code == 201
        created_ids.append(resp.json()["document_id"])
        await asyncio.sleep(0.005)

    for doc_id in created_ids:
        await poll_until_terminal(client, doc_id, "alice")

    # Add a document for bob to ensure isolation
    bob_resp = await client.post(
        "/documents",
        json={"user_id": "bob", "title": "Bob Doc", "content": "Bob cohort insights."},
    )
    assert bob_resp.status_code == 201
    await poll_until_terminal(client, bob_resp.json()["document_id"], "bob")

    # Page 1 (size 2) -> newest 2 items
    p1 = await client.get(
        "/users/alice/documents?page=1&page_size=2",
        headers={"X-User-Id": "alice"},
    )
    assert p1.status_code == 200
    body1 = p1.json()
    assert body1["total"] == 5
    assert body1["has_next"] is True
    assert [d["document_id"] for d in body1["items"]] == [created_ids[4], created_ids[3]]

    # Page 3 (size 2) -> oldest 1 item
    p3 = await client.get(
        "/users/alice/documents?page=3&page_size=2",
        headers={"X-User-Id": "alice"},
    )
    assert p3.status_code == 200
    body3 = p3.json()
    assert body3["has_next"] is False
    assert [d["document_id"] for d in body3["items"]] == [created_ids[0]]

    # Status filter
    filtered_completed = await client.get(
        "/users/alice/documents?status=completed",
        headers={"X-User-Id": "alice"},
    )
    assert filtered_completed.status_code == 200
    assert filtered_completed.json()["total"] == 5

    filtered_queued = await client.get(
        "/users/alice/documents?status=queued",
        headers={"X-User-Id": "alice"},
    )
    assert filtered_queued.status_code == 200
    assert filtered_queued.json()["total"] == 0
