from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, or_, select, update
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session

from stock_import.csv_pipeline.pipeline import (
    apply_snapshot,
    build_snapshot_warning,
    collect_sql_validation_errors,
    count_sql_validation_errors,
    stream_csv_to_staging,
)
from stock_import.domain.enums import OutboxEventType, ReportStatus
from stock_import.domain.exceptions import TransientError, ValidationFailedError
from stock_import.infrastructure.db.models import (
    OutboxEvent,
    Report,
    ReportError,
    ReportRow,
    Stock,
    Warehouse,
)
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.logging import get_logger
from stock_import.settings import Settings

logger = get_logger(__name__)


class ReportProcessor:
    def __init__(self, session: Session, storage: ObjectStorage, settings: Settings) -> None:
        self.session = session
        self.storage = storage
        self.settings = settings

    def process(self, report_id: uuid.UUID) -> str:
        report = self.session.get(Report, report_id)
        if report is None:
            logger.info("report_missing", report_id=str(report_id), stage="process.claim")
            return "missing"
        if report.status == ReportStatus.COMPLETED:
            logger.info(
                "report_already_completed",
                report_id=str(report_id),
                stage="process.claim",
                status=report.status,
            )
            return "already_completed"
        if report.status == ReportStatus.FAILED:
            logger.info(
                "report_already_failed",
                report_id=str(report_id),
                stage="process.claim",
                status=report.status,
            )
            return "already_failed"
        if (report.processing_attempts or 0) >= self.settings.max_processing_attempts:
            now = datetime.now(UTC)
            lease = report.processing_lease_until
            if report.status == ReportStatus.PROCESSING and lease is not None and lease > now:
                return "skipped"
            self.session.rollback()
            self._mark_failed(
                report,
                errors=[],
                errors_count=0,
                truncated=False,
                checksum=None,
                rows_count=None,
                technical_error="исчерпаны попытки обработки",
            )
            return "failed"
        if self._has_earlier_unapplied(report):
            raise TransientError(
                "ожидание завершения предыдущего отчёта",
                retry_forever=True,
            )
        if not self._claim(report):
            return "skipped"
        return self._run_pipeline(report)

    def fail_exhausted(self, report_id: uuid.UUID, message: str) -> None:
        self.session.rollback()
        report = self.session.get(Report, report_id)
        if report is None or report.status in {ReportStatus.COMPLETED, ReportStatus.FAILED}:
            return
        lease = report.processing_lease_until
        if (
            report.status == ReportStatus.PROCESSING
            and lease is not None
            and lease > datetime.now(UTC)
        ):
            return
        self._mark_failed(
            report,
            errors=[],
            errors_count=0,
            truncated=False,
            checksum=None,
            rows_count=None,
            technical_error=message,
        )

    def _has_earlier_unapplied(self, report: Report) -> bool:
        earlier_id = self.session.scalar(
            select(Report.id)
            .where(
                Report.apply_sequence < report.apply_sequence,
                Report.status.in_((ReportStatus.PENDING, ReportStatus.PROCESSING)),
            )
            .limit(1)
        )
        return earlier_id is not None

    def _claim(self, report: Report) -> bool:
        now = datetime.now(UTC)
        lease_until = now + timedelta(seconds=self.settings.processing_lease_seconds)
        result = self.session.execute(
            update(Report)
            .where(Report.id == report.id)
            .where(
                or_(
                    Report.status == ReportStatus.PENDING,
                    (
                        (Report.status == ReportStatus.PROCESSING)
                        & (Report.processing_lease_until.is_not(None))
                        & (Report.processing_lease_until < now)
                    ),
                )
            )
            .values(
                status=ReportStatus.PROCESSING,
                processing_started_at=now,
                processing_lease_until=lease_until,
                processing_attempts=Report.processing_attempts + 1,
                technical_error=None,
                updated_at=now,
            )
        )
        self.session.commit()
        self.session.refresh(report)
        return int(getattr(result, "rowcount", 0) or 0) == 1

    def _release_claim(self, report: Report, *, technical_error: str | None = None) -> None:
        now = datetime.now(UTC)
        self.session.execute(
            update(Report)
            .where(Report.id == report.id)
            .where(Report.status == ReportStatus.PROCESSING)
            .values(
                status=ReportStatus.PENDING,
                processing_lease_until=None,
                technical_error=technical_error,
                updated_at=now,
            )
        )
        self.session.commit()
        self.session.refresh(report)

    def _heartbeat(self, report_id: uuid.UUID) -> None:
        now = datetime.now(UTC)
        lease_until = now + timedelta(seconds=self.settings.processing_lease_seconds)
        hb = Session(bind=self.session.get_bind(), expire_on_commit=False)
        try:
            hb.execute(
                update(Report)
                .where(Report.id == report_id)
                .where(Report.status == ReportStatus.PROCESSING)
                .values(processing_lease_until=lease_until, updated_at=now)
            )
            hb.commit()
        except Exception:
            hb.rollback()
            logger.info("lease_heartbeat_failed", report_id=str(report_id), stage="process.lease")
        finally:
            hb.close()

    def _run_pipeline(self, report: Report) -> str:
        started = datetime.now(UTC)
        logger.info(
            "report_processing_started",
            report_id=str(report.id),
            stage="process.start",
            status=report.status,
        )
        body = None
        try:
            self._heartbeat(report.id)
            body = self.storage.open_stream(report.object_key, version_id=report.object_version)
            load = stream_csv_to_staging(
                self.session,
                report.id,
                body,
                self.settings,
                on_progress=lambda: self._heartbeat(report.id),
            )
            self._heartbeat(report.id)
            parse_error_count = load.errors.count
            sql_error_count = 0
            if load.rows_count:
                self.session.flush()
                load.errors.extend(
                    collect_sql_validation_errors(self.session, report.id, self.settings)
                )
                sql_error_count = count_sql_validation_errors(self.session, report.id)
            total_errors = parse_error_count + sql_error_count
            load.errors.count = total_errors
            if total_errors:
                self.session.rollback()
                self._mark_failed(
                    report,
                    errors=load.errors.items,
                    errors_count=total_errors,
                    truncated=total_errors > len(load.errors.items),
                    checksum=load.checksum_sha256,
                    rows_count=load.rows_count,
                    technical_error=None,
                )
                logger.info(
                    "report_validation_failed",
                    report_id=str(report.id),
                    stage="process.validate",
                    status=ReportStatus.FAILED,
                    rows=load.rows_count,
                    errors_count=total_errors,
                    duration_ms=_duration_ms(started),
                )
                return "failed"

            warehouse_codes = (
                select(ReportRow.warehouse_code).where(ReportRow.report_id == report.id).distinct()
            )
            source_ids = (
                select(Stock.source_report_id)
                .join(Warehouse, Warehouse.id == Stock.warehouse_id)
                .where(Warehouse.code.in_(warehouse_codes))
                .where(Stock.source_report_id.is_not(None))
            )
            previous_rows = self.session.scalar(
                select(Report.rows_count)
                .where(
                    Report.status == ReportStatus.COMPLETED,
                    Report.id != report.id,
                    Report.id.in_(source_ids),
                )
                .order_by(Report.apply_sequence.desc())
                .limit(1)
            )
            self._heartbeat(report.id)
            stats = apply_snapshot(self.session, report.id, self.settings)
            warning = build_snapshot_warning(
                rows_count=load.rows_count,
                previous_rows=previous_rows,
                zeroed_count=stats["zeroed_count"],
                existing_on_warehouses=stats["existing_on_warehouses"],
                settings=self.settings,
            )
            now = datetime.now(UTC)
            report.checksum_sha256 = load.checksum_sha256
            report.rows_count = load.rows_count
            report.created_count = stats["created_count"]
            report.updated_count = stats["updated_count"]
            report.zeroed_count = stats["zeroed_count"]
            report.errors_count = 0
            report.errors_truncated = False
            report.snapshot_warning = warning
            report.status = ReportStatus.COMPLETED
            report.completed_at = now
            report.updated_at = now
            report.technical_error = None
            self.session.commit()
            logger.info(
                "report_completed",
                report_id=str(report.id),
                stage="process.apply",
                status=report.status,
                rows=load.rows_count,
                created=stats["created_count"],
                updated=stats["updated_count"],
                zeroed=stats["zeroed_count"],
                duration_ms=_duration_ms(started),
            )
            return "completed"
        except ValidationFailedError as exc:
            self.session.rollback()
            self._mark_failed(
                report,
                errors=[],
                errors_count=1,
                truncated=False,
                checksum=None,
                rows_count=None,
                technical_error=exc.message,
            )
            logger.info(
                "report_snapshot_blocked",
                report_id=str(report.id),
                stage="process.snapshot",
                status=ReportStatus.FAILED,
                error=exc.message,
                duration_ms=_duration_ms(started),
            )
            return "failed"
        except TransientError:
            self.session.rollback()
            self._release_claim(report)
            raise
        except (OperationalError, InterfaceError, TimeoutError, ConnectionError) as exc:
            self.session.rollback()
            self._release_claim(report, technical_error=exc.__class__.__name__)
            raise TransientError(f"временная ошибка: {exc.__class__.__name__}") from exc
        except Exception as exc:
            self.session.rollback()
            logger.exception(
                "report_processing_error",
                report_id=str(report.id),
                stage="process.error",
                status=report.status,
                error=exc.__class__.__name__,
                duration_ms=_duration_ms(started),
            )
            self._mark_failed(
                report,
                errors=[],
                errors_count=0,
                truncated=False,
                checksum=None,
                rows_count=None,
                technical_error=f"{exc.__class__.__name__}: {exc}",
            )
            return "failed"
        finally:
            if body is not None:
                close = getattr(body, "close", None)
                if close is not None:
                    close()

    def _mark_failed(
        self,
        report: Report,
        *,
        errors: list,
        errors_count: int,
        truncated: bool,
        checksum: str | None,
        rows_count: int | None,
        technical_error: str | None,
    ) -> None:
        now = datetime.now(UTC)
        current = self.session.get(Report, report.id)
        if current is None or current.status == ReportStatus.COMPLETED:
            return
        current.status = ReportStatus.FAILED
        current.errors_count = errors_count
        current.errors_truncated = truncated
        current.checksum_sha256 = checksum
        current.rows_count = rows_count
        current.technical_error = technical_error
        current.processing_lease_until = None
        current.completed_at = now
        current.updated_at = now
        self.session.execute(delete(ReportError).where(ReportError.report_id == current.id))
        for item in errors:
            self.session.add(
                ReportError(
                    report_id=current.id,
                    row_number=item.row_number,
                    field=item.field,
                    message=item.message,
                    raw_data=item.raw_data,
                )
            )
        self.session.commit()


def recover_stale_reports(session: Session, settings: Settings) -> int:
    now = datetime.now(UTC)
    stale = session.scalars(
        select(Report).where(
            Report.status == ReportStatus.PROCESSING,
            Report.processing_lease_until.is_not(None),
            Report.processing_lease_until < now,
        )
    ).all()
    for report in stale:
        report.status = ReportStatus.PENDING
        report.updated_at = now
        report.last_enqueued_at = now
        session.add(
            OutboxEvent(
                event_type=OutboxEventType.REPORT_RETRY,
                payload={"report_id": str(report.id)},
            )
        )
        logger.info(
            "stale_report_requeued",
            report_id=str(report.id),
            stage="process.recover",
            status=report.status,
        )
    return len(stale)


def requeue_stuck_pending(session: Session, settings: Settings) -> int:
    now = datetime.now(UTC)
    cutoff = now - timedelta(seconds=settings.stale_pending_seconds)
    unpublished = {
        event.payload.get("report_id")
        for event in session.scalars(select(OutboxEvent).where(OutboxEvent.published_at.is_(None)))
    }
    pending = session.scalars(
        select(Report).where(
            Report.status == ReportStatus.PENDING,
            Report.created_at <= cutoff,
            or_(
                Report.last_enqueued_at.is_(None),
                Report.last_enqueued_at <= cutoff,
            ),
        )
    ).all()
    count = 0
    for report in pending:
        report_id = str(report.id)
        if report_id in unpublished:
            continue
        session.add(
            OutboxEvent(
                event_type=OutboxEventType.REPORT_RETRY,
                payload={"report_id": report_id},
            )
        )
        report.last_enqueued_at = now
        unpublished.add(report_id)
        count += 1
    return count


def _duration_ms(started: datetime) -> int:
    return int((datetime.now(UTC) - started).total_seconds() * 1000)
