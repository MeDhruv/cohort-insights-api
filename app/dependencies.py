"""FastAPI dependency injection providers."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import Depends, Header, HTTPException, Request, status

from app.config import Settings
from app.models.schemas import validate_user_id_value
from app.services.document_service import DocumentService
from app.services.pipeline_worker import PipelineWorkerPool


@dataclass(frozen=True)
class CrosswalkCaller:
    """Represents either an authenticated user or the trusted external partner CMS."""

    user_id: str | None
    is_partner: bool


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_document_service(request: Request) -> DocumentService:
    return request.app.state.document_service


def get_worker_pool(request: Request) -> PipelineWorkerPool:
    return request.app.state.worker_pool


def get_current_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str:
    """Require and validate caller identity from X-User-Id header."""
    if not x_user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-User-Id header",
        )
    try:
        return validate_user_id_value(x_user_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid X-User-Id header: {exc}",
        ) from exc


def get_optional_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str | None:
    if not x_user_id:
        return None
    try:
        return validate_user_id_value(x_user_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid X-User-Id header: {exc}",
        ) from exc


def get_crosswalk_caller(
    settings: Settings = Depends(get_app_settings),
    x_user_id: str | None = Depends(get_optional_user_id),
    x_partner_key: str | None = Header(default=None, alias="X-Partner-Key"),
) -> CrosswalkCaller:
    """Authenticate either the owning user (X-User-Id) or partner CMS (X-Partner-Key)."""
    if x_partner_key is not None:
        if x_partner_key == settings.partner_api_key:
            return CrosswalkCaller(user_id=None, is_partner=True)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid X-Partner-Key header",
        )
    if x_user_id is not None:
        return CrosswalkCaller(user_id=x_user_id, is_partner=False)
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Authentication required: provide X-User-Id or X-Partner-Key",
    )
