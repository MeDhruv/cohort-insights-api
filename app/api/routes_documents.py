"""Document submission, polling, update, and crosswalk routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Response, status

from app.dependencies import (
    CrosswalkCaller,
    get_crosswalk_caller,
    get_current_user_id,
    get_document_service,
    get_optional_user_id,
)
from app.models.schemas import (
    DocumentResponse,
    PatchDocumentRequest,
    SubmitDocumentRequest,
    SubmitDocumentResponse,
)
from app.repositories.document_repo import VersionConflictError
from app.services.document_service import (
    ClientRefConflictError,
    DocumentNotFoundError,
    DocumentService,
)
from app.services.rate_limit_service import RateLimitExceededError

router = APIRouter(prefix="/documents", tags=["documents"])


@router.post(
    "",
    response_model=SubmitDocumentResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Submit a document for two-stage async processing",
)
async def submit_document(
    payload: SubmitDocumentRequest,
    response: Response,
    caller_user_id: str | None = Depends(get_optional_user_id),
    service: DocumentService = Depends(get_document_service),
) -> SubmitDocumentResponse:
    if caller_user_id is not None and caller_user_id != payload.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="X-User-Id does not match request user_id",
        )
    try:
        result, created = await service.submit_document(payload)
    except RateLimitExceededError as exc:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=str(exc),
        ) from exc
    except ClientRefConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    if not created:
        response.status_code = status.HTTP_200_OK
    return result


# Registered before /{document_id} to make route precedence explicit.
@router.get(
    "/by-ref/{client_doc_ref:path}",
    response_model=DocumentResponse,
    summary="Lookup a document by external client_doc_ref crosswalk",
)
async def get_document_by_ref(
    client_doc_ref: str,
    caller: CrosswalkCaller = Depends(get_crosswalk_caller),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    cleaned = client_doc_ref.strip()
    if not cleaned:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Document not found",
        )
    try:
        return await service.get_document_by_ref(
            client_doc_ref=cleaned,
            user_id=None if caller.is_partner else caller.user_id,
        )
    except DocumentNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Document not found",
        ) from exc


@router.get(
    "/{document_id}",
    response_model=DocumentResponse,
    summary="Poll document processing status, derived results, and freshness",
)
async def get_document(
    document_id: str,
    user_id: str = Depends(get_current_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    try:
        return await service.get_document(document_id=document_id, user_id=user_id)
    except DocumentNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Document not found",
        ) from exc


@router.patch(
    "/{document_id}",
    response_model=DocumentResponse,
    summary="Replace document content in place and trigger full reprocessing",
)
async def patch_document(
    document_id: str,
    payload: PatchDocumentRequest,
    user_id: str = Depends(get_current_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    try:
        return await service.patch_document(
            document_id=document_id,
            user_id=user_id,
            req=payload,
        )
    except DocumentNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Document not found",
        ) from exc
    except VersionConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except RateLimitExceededError as exc:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=str(exc),
        ) from exc
