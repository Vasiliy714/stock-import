from collections.abc import Generator

from fastapi import Depends, Query
from sqlalchemy.orm import Session

from stock_import.application.catalogs import CatalogService
from stock_import.application.uploads import UploadService
from stock_import.infrastructure.db.session import SessionLocal
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.settings import Settings, get_settings


def get_db() -> Generator[Session, None, None]:
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_storage(settings: Settings = Depends(get_settings)) -> ObjectStorage:
    return ObjectStorage(settings)


def get_upload_service(
    session: Session = Depends(get_db),
    storage: ObjectStorage = Depends(get_storage),
    settings: Settings = Depends(get_settings),
) -> UploadService:
    return UploadService(session, storage, settings)


def get_catalog_service(
    session: Session = Depends(get_db),
    storage: ObjectStorage = Depends(get_storage),
    settings: Settings = Depends(get_settings),
) -> CatalogService:
    return CatalogService(session, storage, settings)


def pagination(
    offset: int = Query(0, ge=0, description="Смещение страницы"),
    limit: int = Query(50, ge=1, le=200, description="Размер страницы"),
) -> tuple[int, int]:
    return offset, limit
