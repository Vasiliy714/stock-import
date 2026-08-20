from fastapi import APIRouter, Depends, Response, status
from kombu import Connection
from sqlalchemy import text
from sqlalchemy.orm import Session

from stock_import.api.deps import get_db, get_storage
from stock_import.api.schemas import HealthResponse
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.settings import get_settings

router = APIRouter(tags=["сервис"])


def _postgres(session: Session) -> str:
    session.execute(text("SELECT 1"))
    return "ok"


def _minio(storage: ObjectStorage) -> str:
    storage.internal.head_bucket(Bucket=storage.bucket)
    return "ok"


def _rabbitmq() -> str:
    with Connection(get_settings().rabbitmq_url) as connection:
        connection.connect()
    return "ok"


@router.get("/health", response_model=HealthResponse, summary="Проверка живости сервиса")
def health() -> HealthResponse:
    return HealthResponse(status="ok")


@router.get("/ready", response_model=HealthResponse, summary="Проверка готовности зависимостей")
def ready(
    response: Response,
    session: Session = Depends(get_db),
    storage: ObjectStorage = Depends(get_storage),
) -> HealthResponse:
    details: dict[str, str] = {}
    ok = True
    for name, checker in (
        ("postgres", lambda: _postgres(session)),
        ("minio", lambda: _minio(storage)),
        ("rabbitmq", _rabbitmq),
    ):
        try:
            details[name] = checker()
        except Exception:
            details[name] = "error"
            ok = False
    if not ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(
        status="ok" if ok else "unavailable",
        postgres=details.get("postgres"),
        minio=details.get("minio"),
        rabbitmq=details.get("rabbitmq"),
        details=details,
    )


@router.get(
    "/health/postgres",
    response_model=HealthResponse,
    summary="Проверка PostgreSQL",
)
def health_postgres(session: Session = Depends(get_db)) -> HealthResponse:
    return HealthResponse(status=_postgres(session), postgres="ok")


@router.get("/health/minio", response_model=HealthResponse, summary="Проверка MinIO")
def health_minio(storage: ObjectStorage = Depends(get_storage)) -> HealthResponse:
    return HealthResponse(status=_minio(storage), minio="ok")


@router.get("/health/rabbitmq", response_model=HealthResponse, summary="Проверка RabbitMQ")
def health_rabbitmq() -> HealthResponse:
    return HealthResponse(status=_rabbitmq(), rabbitmq="ok")
