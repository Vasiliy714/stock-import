from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from stock_import.api.v1 import router as v1_router
from stock_import.api.v1.health import router as health_router
from stock_import.domain.exceptions import (
    AppError,
    ConflictError,
    InvalidStateError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitError,
)
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.logging import configure_logging
from stock_import.settings import get_settings

STATUS_MAP = {
    NotFoundError: 404,
    ConflictError: 409,
    InvalidStateError: 409,
    PayloadTooLargeError: 413,
    RateLimitError: 429,
}


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        ObjectStorage(settings).ensure_ready()
        yield

    app = FastAPI(
        title="API импорта остатков",
        version="0.1.0",
        default_response_class=JSONResponse,
        description="Импорт CSV-снимков остатков товаров по складам",
        lifespan=lifespan,
    )

    @app.exception_handler(AppError)
    def app_error_handler(_request: Request, exc: AppError) -> JSONResponse:
        status_code = STATUS_MAP.get(type(exc), 400)
        return JSONResponse(
            status_code=status_code,
            content={"error": exc.code, "message": exc.message},
        )

    app.include_router(health_router)
    app.include_router(v1_router, prefix="/api/v1")
    return app


app = create_app()
