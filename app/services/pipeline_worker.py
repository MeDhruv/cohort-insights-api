"""Two-stage async pipeline worker pool with CAS fencing and retry-with-backoff."""

from __future__ import annotations

import asyncio
import logging
import random
import re
from collections import Counter
from typing import Callable

from app.config import Settings
from app.models.domain import StageName
from app.repositories.document_repo import DocumentRepository
from app.services.cache_service import ContentCacheService
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)

_STOP_WORDS = frozenset(
    {
        "the", "and", "for", "with", "that", "this", "from", "are", "was", "were",
        "have", "has", "had", "into", "over", "under", "about", "after", "before",
        "between", "through", "during", "cohort", "users", "user", "document",
        "data", "their", "they", "them", "been", "being", "will", "would", "could",
        "should", "more", "than", "also", "such", "when", "where", "which", "while",
        "summary", "takeaway", "key", "words", "across", "sentence", "sentences",
    }
)


def generate_mock_summary(title: str, content: str) -> str:
    """Produce a deterministic mock cohort summary from title and content."""
    words = content.split()
    sentences = [s.strip() for s in re.split(r"[.!?]+", content) if s.strip()]
    lead = sentences[0] if sentences else content[:140]
    if len(lead) > 160:
        lead = lead[:157].rstrip() + "..."
    return (
        f"Summary for '{title}': {len(words)} words across {max(1, len(sentences))} "
        f"sentence(s). Key takeaway: {lead}"
    )


def generate_mock_tags(summary: str) -> list[str]:
    """Produce deterministic keyword tags strictly from the stage-1 summary."""
    tokens = re.findall(r"[a-zA-Z]{3,}", summary.lower())
    filtered = [t for t in tokens if t not in _STOP_WORDS and t != "summary" and t != "takeaway"]
    counts = Counter(filtered)
    top = [word for word, _ in counts.most_common(5)]
    if not top:
        top = ["general", "cohort"]
    return top


class PipelineWorkerPool:
    """Manages async worker tasks executing stage-1 (processing) and stage-2 (enriching)."""

    def __init__(
        self,
        *,
        settings: Settings,
        repo: DocumentRepository,
        cache_service: ContentCacheService,
        rate_limiter: RateLimitService,
        rng: random.Random | None = None,
        failure_hook: Callable[[StageName, int, int], bool] | None = None,
    ) -> None:
        self._settings = settings
        self._repo = repo
        self._cache = cache_service
        self._rate_limiter = rate_limiter
        self._rng = rng or random.Random()
        self._failure_hook = failure_hook

        self._queue: asyncio.Queue[tuple[str, StageName, int | None]] = asyncio.Queue(
            maxsize=settings.worker_queue_maxsize
        )
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._sweeper_task: asyncio.Task[None] = None  # type: ignore[assignment]
        self._stop_event = asyncio.Event()
        self._running = False

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def queue_size(self) -> int:
        return self._queue.qsize()

    @property
    def worker_count(self) -> int:
        return len([t for t in self._worker_tasks if not t.done()])

    async def start(self) -> None:
        if self._running:
            return
        self._stop_event.clear()
        self._running = True
        self._worker_tasks = [
            asyncio.create_task(self._worker_loop(idx), name=f"pipeline-worker-{idx}")
            for idx in range(self._settings.worker_concurrency)
        ]
        self._sweeper_task = asyncio.create_task(
            self._sweeper_loop(), name="pipeline-sweeper"
        )
        logger.info(
            "Pipeline worker pool started",
            extra={"concurrency": self._settings.worker_concurrency},
        )

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        self._stop_event.set()
        tasks = list(self._worker_tasks)
        if self._sweeper_task is not None:
            tasks.append(self._sweeper_task)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._worker_tasks.clear()
        self._sweeper_task = None  # type: ignore[assignment]
        logger.info("Pipeline worker pool stopped")

    async def enqueue_stage(
        self,
        document_id: str,
        stage: StageName = StageName.PROCESSING,
        expected_version: int | None = None,
    ) -> None:
        """Push a stage work item onto the dispatch queue without blocking API handlers."""
        item = (document_id, stage, expected_version)
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            logger.warning(
                "Worker queue full; sweeper will pick up document from MongoDB",
                extra={"document_id": document_id, "stage": stage.value},
            )

    async def _worker_loop(self, worker_id: int) -> None:
        while not self._stop_event.is_set():
            try:
                document_id, stage, expected_version = await self._queue.get()
            except asyncio.CancelledError:
                break

            try:
                if stage == StageName.PROCESSING:
                    await self._run_processing_stage(worker_id, document_id, expected_version)
                else:
                    await self._run_enriching_stage(worker_id, document_id, expected_version)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Unexpected error in pipeline worker",
                    extra={
                        "worker_id": worker_id,
                        "document_id": document_id,
                        "stage": stage.value,
                    },
                )
            finally:
                self._queue.task_done()

    async def _sweeper_loop(self) -> None:
        first_run = True
        while not self._stop_event.is_set():
            if not first_run:
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self._settings.sweeper_interval_seconds,
                    )
                    break
                except asyncio.TimeoutError:
                    pass
                except asyncio.CancelledError:
                    break
            first_run = False

            try:
                pending_docs = await self._repo.find_pending_or_stale_jobs(
                    stale_lock_seconds=self._settings.stage_stale_lock_seconds,
                    limit=50,
                )
                for doc in pending_docs:
                    doc_id = str(doc["_id"])
                    version = doc["content_version"]
                    if doc["status"] == "queued":
                        await self.enqueue_stage(doc_id, StageName.PROCESSING, version)
                    elif doc["status"] == "enriching":
                        await self.enqueue_stage(doc_id, StageName.ENRICHING, version)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Pipeline sweeper iteration failed")

    def _should_fail(self, stage: StageName, attempt: int, version: int) -> bool:
        if self._failure_hook is not None:
            return self._failure_hook(stage, attempt, version)
        prob = (
            self._settings.stage1_failure_prob
            if stage == StageName.PROCESSING
            else self._settings.stage2_failure_prob
        )
        return self._rng.random() < prob

    def _backoff_seconds(self, retry_index: int) -> float:
        delay = self._settings.retry_base_delay_seconds * (2**retry_index)
        return min(self._settings.retry_max_delay_seconds, delay)

    async def _run_processing_stage(
        self, worker_id: int, document_id: str, expected_version: int | None
    ) -> None:
        doc = await self._repo.claim_stage_processing(document_id, expected_version)
        if doc is None:
            return

        version: int = doc["content_version"]
        content_hash: str = doc["content_hash"]
        run_id: str = doc["active_run_id"]
        user_id: str = doc["user_id"]
        title: str = doc["title"]
        content: str = doc["content"]

        logger.info(
            "Stage processing claimed",
            extra={
                "worker_id": worker_id,
                "document_id": document_id,
                "content_version": version,
                "active_run_id": run_id,
            },
        )

        max_attempts = 1 + self._settings.max_stage_retries
        for attempt in range(1, max_attempts + 1):
            delay = self._rng.uniform(
                self._settings.stage1_min_seconds,
                self._settings.stage1_max_seconds,
            )
            if delay > 0:
                await asyncio.sleep(delay)

            if self._should_fail(StageName.PROCESSING, attempt, version):
                error_code = "STAGE1_PROCESSING_ERROR"
                error_msg = f"Simulated processing failure on attempt {attempt}"
                if attempt < max_attempts:
                    updated = await self._repo.mark_stage_retry_attempt(
                        document_id=document_id,
                        stage_name=StageName.PROCESSING,
                        content_version=version,
                        active_run_id=run_id,
                        error_code=error_code,
                        error_message=error_msg,
                    )
                    if updated is None:
                        logger.info(
                            "Stage processing retry aborted because document was superseded",
                            extra={"document_id": document_id, "content_version": version},
                        )
                        return
                    await asyncio.sleep(self._backoff_seconds(attempt - 1))
                    continue

                failed_doc = await self._repo.fail_stage_permanently(
                    document_id=document_id,
                    stage_name=StageName.PROCESSING,
                    content_version=version,
                    active_run_id=run_id,
                    error_code=error_code,
                    error_message=error_msg,
                )
                if failed_doc is not None:
                    await self._rate_limiter.release_slot(user_id)
                    logger.warning(
                        "Stage processing permanently failed",
                        extra={
                            "document_id": document_id,
                            "content_version": version,
                            "attempts": attempt,
                        },
                    )
                return

            summary_text = generate_mock_summary(title, content)
            updated = await self._repo.complete_stage_processing(
                document_id=document_id,
                content_version=version,
                content_hash=content_hash,
                active_run_id=run_id,
                summary_text=summary_text,
            )
            if updated is None:
                logger.info(
                    "Stage processing completion fenced out by newer version",
                    extra={"document_id": document_id, "content_version": version},
                )
                return

            logger.info(
                "Stage processing completed",
                extra={"document_id": document_id, "content_version": version},
            )
            await self.enqueue_stage(document_id, StageName.ENRICHING, version)
            return

    async def _run_enriching_stage(
        self, worker_id: int, document_id: str, expected_version: int | None
    ) -> None:
        doc = await self._repo.claim_stage_enriching(document_id, expected_version)
        if doc is None:
            return

        version: int = doc["content_version"]
        content_hash: str = doc["content_hash"]
        run_id: str = doc["active_run_id"]
        user_id: str = doc["user_id"]

        proc_result = doc["stages"]["processing"].get("result")
        if (
            not proc_result
            or proc_result.get("content_version") != version
            or proc_result.get("content_hash") != content_hash
        ):
            logger.warning(
                "Stage enriching aborted due to stage-1 provenance mismatch",
                extra={"document_id": document_id, "content_version": version},
            )
            return

        summary_text: str = proc_result["text"]
        logger.info(
            "Stage enriching claimed",
            extra={
                "worker_id": worker_id,
                "document_id": document_id,
                "content_version": version,
                "active_run_id": run_id,
            },
        )

        max_attempts = 1 + self._settings.max_stage_retries
        for attempt in range(1, max_attempts + 1):
            delay = self._rng.uniform(
                self._settings.stage2_min_seconds,
                self._settings.stage2_max_seconds,
            )
            if delay > 0:
                await asyncio.sleep(delay)

            if self._should_fail(StageName.ENRICHING, attempt, version):
                error_code = "STAGE2_ENRICHING_ERROR"
                error_msg = f"Simulated enriching failure on attempt {attempt}"
                if attempt < max_attempts:
                    updated = await self._repo.mark_stage_retry_attempt(
                        document_id=document_id,
                        stage_name=StageName.ENRICHING,
                        content_version=version,
                        active_run_id=run_id,
                        error_code=error_code,
                        error_message=error_msg,
                    )
                    if updated is None:
                        logger.info(
                            "Stage enriching retry aborted because document was superseded",
                            extra={"document_id": document_id, "content_version": version},
                        )
                        return
                    await asyncio.sleep(self._backoff_seconds(attempt - 1))
                    continue

                failed_doc = await self._repo.fail_stage_permanently(
                    document_id=document_id,
                    stage_name=StageName.ENRICHING,
                    content_version=version,
                    active_run_id=run_id,
                    error_code=error_code,
                    error_message=error_msg,
                )
                if failed_doc is not None:
                    await self._rate_limiter.release_slot(user_id)
                    logger.warning(
                        "Stage enriching permanently failed; stage-1 summary preserved",
                        extra={
                            "document_id": document_id,
                            "content_version": version,
                            "attempts": attempt,
                        },
                    )
                return

            tags = generate_mock_tags(summary_text)
            completed = await self._repo.complete_stage_enriching(
                document_id=document_id,
                content_version=version,
                content_hash=content_hash,
                active_run_id=run_id,
                tags=tags,
            )
            if completed is None:
                logger.info(
                    "Stage enriching completion fenced out by newer version",
                    extra={"document_id": document_id, "content_version": version},
                )
                return

            await self._rate_limiter.release_slot(user_id)
            await self._cache.set_cached_result(
                content_hash=content_hash,
                summary_text=summary_text,
                summary_produced_at=proc_result["produced_at"],
                tags=tags,
                tags_produced_at=completed["stages"]["enriching"]["result"]["produced_at"],
            )
            logger.info(
                "Stage enriching completed",
                extra={"document_id": document_id, "content_version": version},
            )
            return
