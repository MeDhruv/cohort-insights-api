"""Integration tests for two-stage pipeline, partial failure preservation, retries, and worker races."""

from __future__ import annotations

import asyncio
from typing import Any

from app.models.domain import StageName
from tests.conftest import poll_until_terminal


async def test_two_stage_pipeline_completes_with_matching_provenance(api_client: Any) -> None:
    _, client = api_client

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Q1 Expansion",
            "content": "Enterprise cohorts expanded seat counts across analytics teams.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    final = await poll_until_terminal(client, doc_id, "alice")
    assert final["status"] == "completed"
    assert final["stages"]["processing"]["status"] == "completed"
    assert final["stages"]["enriching"]["status"] == "completed"
    assert final["summary"]["content_version"] == 1
    assert final["tags"]["content_version"] == 1
    assert final["summary"]["content_hash"] == final["content_hash"]
    assert final["tags"]["content_hash"] == final["content_hash"]
    assert final["freshness"]["is_current"] is True
    assert final["freshness"]["is_stale"] is False
    assert final["freshness"]["reason"] == "up_to_date"


async def test_enriching_failure_preserves_processing_summary_and_identifies_failed_stage(
    app_factory: Any,
) -> None:
    app, client = await app_factory(
        stage1_failure_prob=0.0,
        stage2_failure_prob=1.0,
        max_stage_retries=1,
    )
    # Deterministic check: stage 2 always fails, stage 1 succeeds
    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Churn Diagnostic",
            "content": "Onboarding friction caused early churn in SMB cohorts.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    final = await poll_until_terminal(client, doc_id, "alice")
    assert final["status"] == "failed"
    # Stage 1 partial progress is preserved and NOT redone
    assert final["stages"]["processing"]["status"] == "completed"
    assert final["stages"]["processing"]["attempts"] == 1
    assert final["summary"] is not None
    assert "Churn Diagnostic" in final["summary"]["text"]

    # Stage 2 failed after initial attempt + 1 retry = 2 attempts
    assert final["stages"]["enriching"]["status"] == "failed"
    assert final["stages"]["enriching"]["attempts"] == 2
    assert final["stages"]["enriching"]["error"]["code"] == "STAGE2_ENRICHING_ERROR"
    assert final["tags"] is None
    assert final["freshness"]["is_current"] is False
    assert final["freshness"]["reason"] == "enriching_failed"

    # Rate limit slot was released on terminal failure
    resp2 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Followup", "content": "New submission works."},
    )
    assert resp2.status_code == 201
    assert app.state.worker_pool.is_running


async def test_stage2_transient_failure_retries_without_redoing_stage1(
    app_factory: Any,
) -> None:
    app, client = await app_factory(max_stage_retries=2)

    attempts_seen: list[tuple[StageName, int]] = []

    def fail_stage2_once(stage: StageName, attempt: int, version: int) -> bool:
        attempts_seen.append((stage, attempt))
        return stage == StageName.ENRICHING and attempt == 1

    app.state.worker_pool._failure_hook = fail_stage2_once

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Retry Proof",
            "content": "Transient stage 2 network glitch recovers via backoff retry.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    final = await poll_until_terminal(client, doc_id, "alice")
    assert final["status"] == "completed"
    # Stage 1 ran exactly once; stage 2 ran twice (failed once, succeeded on retry)
    assert final["stages"]["processing"]["attempts"] == 1
    assert final["stages"]["enriching"]["attempts"] == 2
    assert (StageName.PROCESSING, 1) in attempts_seen
    assert (StageName.ENRICHING, 1) in attempts_seen
    assert (StageName.ENRICHING, 2) in attempts_seen
    assert attempts_seen.count((StageName.PROCESSING, 1)) == 1


async def test_concurrent_workers_cannot_double_claim_same_stage(api_client: Any) -> None:
    app, client = api_client
    await app.state.worker_pool.stop()

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Claim Race",
            "content": "Only one worker should win atomic stage claim.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    repo = app.state.document_repo
    claims = await asyncio.gather(
        repo.claim_stage_processing(doc_id, 1),
        repo.claim_stage_processing(doc_id, 1),
        repo.claim_stage_processing(doc_id, 1),
    )
    winners = [c for c in claims if c is not None]
    assert len(winners) == 1
    assert winners[0]["stages"]["processing"]["attempts"] == 1
