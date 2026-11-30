"""Health check endpoint verifying MongoDB, Redis, and worker pool."""

from __future__ import annotations

import time
from fastapi import APIRouter, Request, Response, status

from app.models.schemas import DependencyHealth, HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse, summary="Service health check")
async def health_check(request: Request, response: Response) -> HealthResponse:
    mongo_health: DependencyHealth
    redis_health: DependencyHealth

    t0 = time.perf_counter()
    try:
        await request.app.state.mongo_manager.ping()
        mongo_health = DependencyHealth(
            status="up",
            latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        )
    except Exception as exc:
        mongo_health = DependencyHealth(
            status="down",
            latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
            detail=str(exc),
        )

    t1 = time.perf_counter()
    try:
        await request.app.state.redis_manager.ping()
        redis_health = DependencyHealth(
            status="up",
            latency_ms=round((time.perf_counter() - t1) * 1000.0, 2),
        )
    except Exception as exc:
        redis_health = DependencyHealth(
            status="down",
            latency_ms=round((time.perf_counter() - t1) * 1000.0, 2),
            detail=str(exc),
        )

    worker_pool = request.app.state.worker_pool
    pool_info = {
        "running": worker_pool.is_running,
        "active_workers": worker_pool.worker_count,
        "queue_size": worker_pool.queue_size,
    }

    if mongo_health.status == "down":
        overall = "unhealthy"
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    elif redis_health.status == "down" or not worker_pool.is_running:
        overall = "degraded"
    else:
        overall = "ok"

    return HealthResponse(
        status=overall,  # type: ignore[arg-type]
        mongo=mongo_health,
        redis=redis_health,
        worker_pool=pool_info,
    )
