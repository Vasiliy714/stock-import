from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from stock_import.domain.enums import OutboxEventType
from stock_import.infrastructure.db.models import OutboxEvent
from stock_import.logging import get_logger
from stock_import.settings import Settings

logger = get_logger(__name__)


def dispatch_outbox(session: Session, settings: Settings, send) -> int:
    events = session.scalars(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.id)
        .with_for_update(skip_locked=True)
        .limit(settings.outbox_batch_size)
    ).all()
    published = 0
    now = datetime.now(UTC)
    for event in events:
        report_id = event.payload.get("report_id")
        try:
            send(
                "stock_import.process_report",
                args=[report_id],
                queue=settings.celery_queue,
            )
        except Exception as exc:
            event.attempts += 1
            event.last_error = exc.__class__.__name__
            logger.info(
                "outbox_publish_failed",
                event_id=event.id,
                report_id=report_id,
                stage="outbox.dispatch",
                error=exc.__class__.__name__,
            )
            continue
        event.published_at = now
        event.attempts += 1
        event.last_error = None
        published += 1
        logger.info(
            "outbox_published",
            event_id=event.id,
            report_id=report_id,
            event_type=event.event_type or OutboxEventType.REPORT_UPLOADED,
            stage="outbox.dispatch",
        )
    return published
