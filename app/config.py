"""Environment-based application configuration."""

from __future__ import annotations

import os
from functools import lru_cache
from pydantic import BaseModel, Field, model_validator


def _getenv_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw is not None and raw != "" else default


def _getenv_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None and raw != "" else default


class Settings(BaseModel):
    """Validated runtime settings loaded from environment variables."""

    app_name: str = "Cohort Insights API"
    app_env: str = "development"
    log_level: str = "INFO"

    mongodb_uri: str = "mongodb://localhost:27017"
    mongodb_db_name: str = "cohort_insights"

    redis_url: str = "redis://localhost:6379/0"
    redis_socket_timeout_seconds: float = Field(default=1.0, gt=0.0)
    rate_limit_max_active_jobs: int = Field(default=3, ge=1)
    rate_limit_key_ttl_seconds: int = Field(default=3600, ge=60)
    content_cache_ttl_seconds: int = Field(default=86400, ge=60)

    partner_api_key: str = "partner-secret-key-change-me"

    worker_concurrency: int = Field(default=4, ge=1, le=64)
    worker_queue_maxsize: int = Field(default=1000, ge=10)
    sweeper_interval_seconds: float = Field(default=5.0, gt=0.0)
    stage_stale_lock_seconds: float = Field(default=120.0, gt=0.0)

    stage1_min_seconds: float = Field(default=10.0, ge=0.0)
    stage1_max_seconds: float = Field(default=20.0, ge=0.0)
    stage1_failure_prob: float = Field(default=0.10, ge=0.0, le=1.0)

    stage2_min_seconds: float = Field(default=5.0, ge=0.0)
    stage2_max_seconds: float = Field(default=15.0, ge=0.0)
    stage2_failure_prob: float = Field(default=0.10, ge=0.0, le=1.0)

    max_stage_retries: int = Field(default=2, ge=0, le=10)
    retry_base_delay_seconds: float = Field(default=1.0, ge=0.0)
    retry_max_delay_seconds: float = Field(default=8.0, ge=0.0)

    @model_validator(mode="after")
    def validate_ranges(self) -> "Settings":
        if self.stage1_min_seconds > self.stage1_max_seconds:
            raise ValueError("stage1_min_seconds must be <= stage1_max_seconds")
        if self.stage2_min_seconds > self.stage2_max_seconds:
            raise ValueError("stage2_min_seconds must be <= stage2_max_seconds")
        if self.retry_base_delay_seconds > self.retry_max_delay_seconds:
            raise ValueError("retry_base_delay_seconds must be <= retry_max_delay_seconds")
        return self

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            app_name=os.getenv("APP_NAME", "Cohort Insights API"),
            app_env=os.getenv("APP_ENV", "development"),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
            mongodb_uri=os.getenv("MONGODB_URI", "mongodb://localhost:27017"),
            mongodb_db_name=os.getenv("MONGODB_DB_NAME", "cohort_insights"),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            redis_socket_timeout_seconds=_getenv_float("REDIS_SOCKET_TIMEOUT_SECONDS", 1.0),
            rate_limit_max_active_jobs=_getenv_int("RATE_LIMIT_MAX_ACTIVE_JOBS", 3),
            rate_limit_key_ttl_seconds=_getenv_int("RATE_LIMIT_KEY_TTL_SECONDS", 3600),
            content_cache_ttl_seconds=_getenv_int("CONTENT_CACHE_TTL_SECONDS", 86400),
            partner_api_key=os.getenv("PARTNER_API_KEY", "partner-secret-key-change-me"),
            worker_concurrency=_getenv_int("WORKER_CONCURRENCY", 4),
            worker_queue_maxsize=_getenv_int("WORKER_QUEUE_MAXSIZE", 1000),
            sweeper_interval_seconds=_getenv_float("SWEEPER_INTERVAL_SECONDS", 5.0),
            stage_stale_lock_seconds=_getenv_float("STAGE_STALE_LOCK_SECONDS", 120.0),
            stage1_min_seconds=_getenv_float("STAGE1_MIN_SECONDS", 10.0),
            stage1_max_seconds=_getenv_float("STAGE1_MAX_SECONDS", 20.0),
            stage1_failure_prob=_getenv_float("STAGE1_FAILURE_PROB", 0.10),
            stage2_min_seconds=_getenv_float("STAGE2_MIN_SECONDS", 5.0),
            stage2_max_seconds=_getenv_float("STAGE2_MAX_SECONDS", 15.0),
            stage2_failure_prob=_getenv_float("STAGE2_FAILURE_PROB", 0.10),
            max_stage_retries=_getenv_int("MAX_STAGE_RETRIES", 2),
            retry_base_delay_seconds=_getenv_float("RETRY_BASE_DELAY_SECONDS", 1.0),
            retry_max_delay_seconds=_getenv_float("RETRY_MAX_DELAY_SECONDS", 8.0),
        )


@lru_cache
def get_settings() -> Settings:
    return Settings.from_env()
