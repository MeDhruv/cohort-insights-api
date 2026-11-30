"""User-scoped document listing routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.dependencies import get_current_user_id, get_document_service
from app.models.domain import DocumentStatus
from app.models.schemas import DocumentListResponse
from app.services.document_service import DocumentService

router = APIRouter(prefix="/users", tags=["users"])


@router.get(
    "/{user_id}/documents",
    response_model=DocumentListResponse,
    summary="List a user's documents newest first with pagination and optional status filter",
)
async def list_user_documents(
    user_id: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    doc_status: DocumentStatus | None = Query(default=None, alias="status"),
    caller_user_id: str = Depends(get_current_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentListResponse:
    if caller_user_id != user_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Not found",
        )
    return await service.list_user_documents(
        user_id=user_id,
        page=page,
        page_size=page_size,
        status=doc_status,
    )
