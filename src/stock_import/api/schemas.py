from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class Page[T](BaseModel):
    items: list[T] = Field(description="Элементы текущей страницы")
    offset: int = Field(description="Смещение страницы")
    limit: int = Field(description="Размер страницы")
    total: int = Field(description="Всего записей")


class CreateUploadRequest(BaseModel):
    filename: str = Field(min_length=1, max_length=255, description="Исходное имя файла")
    size_bytes: int = Field(ge=1, description="Объявленный размер файла в байтах")
    content_type: str = Field(default="text/csv", description="MIME-тип файла")


class UploadSessionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    upload_id: UUID = Field(validation_alias="id", description="Идентификатор сессии загрузки")
    status: str = Field(description="Статус сессии загрузки")
    original_filename: str = Field(description="Исходное имя файла")
    part_size_bytes: int = Field(description="Размер части multipart в байтах")
    parts_count: int = Field(description="Число частей multipart")
    expires_at: datetime = Field(description="Срок действия сессии")
    report_id: UUID | None = Field(default=None, description="Идентификатор созданного отчёта")
    declared_size_bytes: int | None = Field(default=None, description="Объявленный размер файла")
    actual_size_bytes: int | None = Field(default=None, description="Фактический размер объекта")


class PartsRequest(BaseModel):
    part_numbers: list[int] = Field(min_length=1, description="Номера частей для presigned URL")


class PresignedPart(BaseModel):
    part_number: int = Field(description="Номер части")
    url: str = Field(description="Presigned URL для загрузки части")
    expires_at: datetime = Field(description="Срок действия URL")


class PartsResponse(BaseModel):
    upload_id: UUID = Field(description="Идентификатор сессии загрузки")
    parts: list[PresignedPart] = Field(description="Список presigned URL частей")


class CompletePart(BaseModel):
    part_number: int = Field(ge=1, description="Номер загруженной части")
    etag: str = Field(min_length=1, description="ETag части из ответа MinIO")


class CompleteUploadRequest(BaseModel):
    parts: list[CompletePart] = Field(min_length=1, description="Список загруженных частей")


class CompleteUploadResponse(BaseModel):
    upload_id: UUID = Field(description="Идентификатор сессии загрузки")
    report_id: UUID = Field(description="Идентификатор созданного отчёта")
    status: str = Field(description="Статус отчёта")


class ReportResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID = Field(description="Идентификатор отчёта")
    apply_sequence: int = Field(description="Порядок применения отчёта")
    original_filename: str = Field(description="Исходное имя файла")
    object_key: str = Field(description="Ключ объекта в MinIO")
    object_version: str | None = Field(default=None, description="Версия объекта в MinIO")
    size_bytes: int = Field(description="Размер файла в байтах")
    checksum_sha256: str | None = Field(default=None, description="SHA-256 содержимого")
    status: str = Field(description="Статус обработки отчёта")
    rows_count: int | None = Field(default=None, description="Число строк CSV")
    created_count: int | None = Field(default=None, description="Созданных остатков")
    updated_count: int | None = Field(default=None, description="Обновлённых остатков")
    zeroed_count: int | None = Field(default=None, description="Обнулённых остатков")
    errors_count: int = Field(description="Число ошибок валидации")
    errors_truncated: bool = Field(description="Сохранены не все ошибки")
    technical_error: str | None = Field(default=None, description="Техническая ошибка обработки")
    snapshot_warning: dict | None = Field(
        default=None, description="Предупреждение о подозрительном снимке"
    )
    created_at: datetime = Field(description="Время создания")
    updated_at: datetime = Field(description="Время обновления")
    completed_at: datetime | None = Field(default=None, description="Время завершения")
    processing_started_at: datetime | None = Field(
        default=None, description="Время начала обработки"
    )


class ReportErrorResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    row_number: int | None = Field(default=None, description="Номер строки CSV")
    field: str | None = Field(default=None, description="Поле с ошибкой")
    message: str = Field(description="Текст ошибки")
    raw_data: str | None = Field(default=None, description="Исходная запись CSV")


class DownloadResponse(BaseModel):
    report_id: UUID = Field(description="Идентификатор отчёта")
    url: str = Field(description="Presigned URL исходного CSV")
    expires_in_seconds: int = Field(description="Срок действия URL в секундах")


class WarehouseResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID = Field(description="Идентификатор склада")
    code: str = Field(description="Код склада")
    name: str = Field(description="Название склада")
    created_at: datetime = Field(description="Время создания")
    updated_at: datetime = Field(description="Время обновления")


class ProductResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID = Field(description="Идентификатор товара")
    sku: str = Field(description="Артикул товара")
    name: str = Field(description="Название товара")
    created_at: datetime = Field(description="Время создания")
    updated_at: datetime = Field(description="Время обновления")


class StockResponse(BaseModel):
    id: UUID = Field(description="Идентификатор остатка")
    warehouse_id: UUID = Field(description="Идентификатор склада")
    warehouse_code: str = Field(description="Код склада")
    warehouse_name: str = Field(description="Название склада")
    product_id: UUID = Field(description="Идентификатор товара")
    sku: str = Field(description="Артикул товара")
    product_name: str = Field(description="Название товара")
    quantity: int = Field(description="Количество")
    source_report_id: UUID | None = Field(
        default=None, description="Отчёт, из которого взят остаток"
    )
    updated_at: datetime = Field(description="Время обновления")


class HealthResponse(BaseModel):
    status: str = Field(description="Статус проверки")
    postgres: str | None = Field(default=None, description="Статус PostgreSQL")
    minio: str | None = Field(default=None, description="Статус MinIO")
    rabbitmq: str | None = Field(default=None, description="Статус RabbitMQ")
    details: dict[str, str] = Field(
        default_factory=dict, description="Детали проверки зависимостей"
    )
