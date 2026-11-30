"""Integration tests for client_doc_ref crosswalk lookup and repeat-submission semantics."""

from __future__ import annotations

import asyncio
from typing import Any

from tests.conftest import poll_until_terminal


async def test_crosswalk_lookup_ownership_and_partner_access(api_client: Any) -> None:
    app, client = api_client

    # Verify partial unique index exists on client_doc_ref
    index_names = {idx.document["name"] for idx in app.state.mongo_manager.documents.indexes}
    assert "uq_client_doc_ref" in index_names

    # Multiple documents without client_doc_ref are allowed (partial index ignores None)
    r_none1 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "No Ref 1", "content": "First doc without ref."},
    )
    r_none2 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "No Ref 2", "content": "Second doc without ref."},
    )
    assert r_none1.status_code == 201
    assert r_none2.status_code == 201

    # Document with client_doc_ref
    r_ref = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Partner Synced",
            "content": "Partner CMS article about retention cohorts.",
            "client_doc_ref": "cms/article-42",
        },
    )
    assert r_ref.status_code == 201
    doc_id = r_ref.json()["document_id"]
    await poll_until_terminal(client, doc_id, "alice")

    # Owner lookup succeeds
    owner_lookup = await client.get(
        "/documents/by-ref/cms/article-42",
        headers={"X-User-Id": "alice"},
    )
    assert owner_lookup.status_code == 200
    assert owner_lookup.json()["document_id"] == doc_id

    # Non-owner lookup returns 404
    non_owner = await client.get(
        "/documents/by-ref/cms/article-42",
        headers={"X-User-Id": "bob"},
    )
    assert non_owner.status_code == 404

    # External partner CMS lookup with valid X-Partner-Key succeeds
    partner_lookup = await client.get(
        "/documents/by-ref/cms/article-42",
        headers={"X-Partner-Key": "test-partner-key"},
    )
    assert partner_lookup.status_code == 200
    assert partner_lookup.json()["document_id"] == doc_id

    # Invalid partner key rejected
    bad_partner = await client.get(
        "/documents/by-ref/cms/article-42",
        headers={"X-Partner-Key": "wrong-key"},
    )
    assert bad_partner.status_code == 401


async def test_repeat_client_doc_ref_idempotent_vs_different_content_conflict(
    api_client: Any,
) -> None:
    _, client = api_client

    payload = {
        "user_id": "alice",
        "title": "CMS Payload",
        "content": "Canonical content v1 for cms-ref-99.",
        "client_doc_ref": "cms-ref-99",
    }
    first = await client.post("/documents", json=payload)
    assert first.status_code == 201
    doc_id = first.json()["document_id"]

    # Repeat submission with identical ref & content -> idempotent 200 replay
    retry = await client.post("/documents", json=payload)
    assert retry.status_code == 200
    assert retry.json()["document_id"] == doc_id
    assert retry.json()["idempotent_replay"] is True

    # Repeat submission with same ref and different content returns 409 Conflict
    conflict = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "CMS Payload",
            "content": "Updated partner draft v2 that should go through PATCH.",
            "client_doc_ref": "cms-ref-99",
        },
    )
    assert conflict.status_code == 409
    assert "PATCH" in conflict.json()["detail"]

    # Repeat submission with same ref, same content, but different title also conflicts
    title_conflict = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Different Title",
            "content": payload["content"],
            "client_doc_ref": "cms-ref-99",
        },
    )
    assert title_conflict.status_code == 409

    # Repeat submission by DIFFERENT user with same ref -> 409 without leaking owner doc_id
    cross_user = await client.post(
        "/documents",
        json={
            "user_id": "bob",
            "title": "Collision",
            "content": "Canonical content v1 for cms-ref-99.",
            "client_doc_ref": "cms-ref-99",
        },
    )
    assert cross_user.status_code == 409
    assert doc_id not in cross_user.json()["detail"]


async def test_concurrent_duplicate_client_doc_ref_submissions_resolve_cleanly(
    api_client: Any,
) -> None:
    _, client = api_client
    payload = {
        "user_id": "alice",
        "title": "Concurrent Retry",
        "content": "Simultaneous retry from partner webhook.",
        "client_doc_ref": "cms-concurrent-1",
    }
    r1, r2 = await asyncio.gather(
        client.post("/documents", json=payload),
        client.post("/documents", json=payload),
    )
    codes = sorted([r1.status_code, r2.status_code])
    assert codes == [200, 201]
    assert r1.json()["document_id"] == r2.json()["document_id"]
