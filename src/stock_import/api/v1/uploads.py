from uuid import UUID

from fastapi import APIRouter, Depends, File, UploadFile, status

from stock_import.api.deps import get_upload_service
from stock_import.api.schemas import (
    CompleteUploadRequest,
    CompleteUploadResponse,
    CreateUploadRequest,
    PartsRequest,
    PartsResponse,
    PresignedPart,
    UploadSessionResponse,
)
from stock_import.application.uploads import UploadService

router = APIRouter(prefix="/uploads", tags=["загрузки"])


@router.post(
    "",
    response_model=UploadSessionResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Создать сессию загрузки",
)
def create_upload(
    payload: CreateUploadRequest,
    service: UploadService = Depends(get_upload_service),
) -> UploadSessionResponse:
    upload = service.create_session(payload.filename, payload.size_bytes, payload.content_type)
    return UploadSessionResponse.model_validate(upload)


@router.post(
    "/{upload_id}/parts",
    response_model=PartsResponse,
    summary="Получить presigned URL частей",
)
def create_parts(
    upload_id: UUID,
    payload: PartsRequest,
    service: UploadService = Depends(get_upload_service),
) -> PartsResponse:
    result = service.create_part_urls(upload_id, payload.part_numbers)
    return PartsResponse(
        upload_id=result["upload_id"],
        parts=[PresignedPart.model_validate(item) for item in result["parts"]],
    )


@router.post(
    "/{upload_id}/complete",
    response_model=CompleteUploadResponse,
    summary="Завершить multipart-загрузку",
)
def complete_upload(
    upload_id: UUID,
    payload: CompleteUploadRequest,
    service: UploadService = Depends(get_upload_service),
) -> CompleteUploadResponse:
    report = service.complete(
        upload_id,
        [item.model_dump() for item in payload.parts],
    )
    return CompleteUploadResponse(
        upload_id=upload_id,
        report_id=report.id,
        status=report.status,
    )


@router.post(
    "/{upload_id}/abort",
    response_model=UploadSessionResponse,
    summary="Отменить сессию загрузки",
)
def abort_upload(
    upload_id: UUID,
    service: UploadService = Depends(get_upload_service),
) -> UploadSessionResponse:
    upload = service.abort(upload_id)
    return UploadSessionResponse.model_validate(upload)


@router.put(
    "/{upload_id}/content",
    response_model=CompleteUploadResponse,
    summary="Потоково загрузить CSV",
)
def upload_content(
    upload_id: UUID,
    file: UploadFile = File(..., description="CSV-снимок, загружается в MinIO потоком"),
    service: UploadService = Depends(get_upload_service),
) -> CompleteUploadResponse:
    report = service.upload_stream(upload_id, file.file)
    return CompleteUploadResponse(
        upload_id=upload_id,
        report_id=report.id,
        status=report.status,
    )
