from __future__ import annotations

from uuid import UUID

from celery.exceptions import MaxRetriesExceededError
from celery.utils.log import get_task_logger

from stock_import.application.outbox import dispatch_outbox
from stock_import.application.processing import (
    ReportProcessor,
    recover_stale_reports,
    requeue_stuck_pending,
)
from stock_import.application.uploads import UploadService
from stock_import.celery_app import celery_app
from stock_import.domain.exceptions import TransientError
from stock_import.infrastructure.db.session import SessionLocal
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.logging import configure_logging
from stock_import.settings import get_settings

configure_logging(get_settings())
logger = get_task_logger(__name__)


@celery_app.task(
    name="stock_import.process_report",
    bind=True,
    max_retries=8,
    retry_backoff=True,
    retry_backoff_max=120,
    retry_jitter=True,
    acks_late=True,
)
def process_report(self, report_id: str) -> str:
    settings = get_settings()
    storage = ObjectStorage(settings)
    session = SessionLocal()
    try:
        processor = ReportProcessor(session, storage, settings)
        try:
            return processor.process(UUID(report_id))
        except TransientError as exc:
            try:
                raise self.retry(exc=exc)
            except MaxRetriesExceededError:
                if exc.retry_forever:
                    return "deferred"
                processor.fail_exhausted(
                    UUID(report_id),
                    f"исчерпаны попытки обработки: {exc.message}",
                )
                return "failed"
    finally:
        session.close()


@celery_app.task(name="stock_import.dispatch_outbox")
def dispatch_outbox_task() -> int:
    settings = get_settings()
    session = SessionLocal()
    try:
        published = dispatch_outbox(session, settings, celery_app.send_task)
        session.commit()
        return published
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


@celery_app.task(name="stock_import.expire_uploads")
def expire_uploads_task() -> int:
    settings = get_settings()
    storage = ObjectStorage(settings)
    session = SessionLocal()
    try:
        count = UploadService(session, storage, settings).expire_stale()
        session.commit()
        return count
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


@celery_app.task(name="stock_import.recover_stale_reports")
def recover_stale_reports_task() -> int:
    settings = get_settings()
    session = SessionLocal()
    try:
        count = recover_stale_reports(session, settings)
        session.commit()
        return count
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


@celery_app.task(name="stock_import.requeue_stuck_pending")
def requeue_stuck_pending_task() -> int:
    settings = get_settings()
    session = SessionLocal()
    try:
        count = requeue_stuck_pending(session, settings)
        session.commit()
        return count
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
