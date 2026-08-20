from __future__ import annotations

import math
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from typing import BinaryIO, NoReturn

from sqlalchemy import func, or_, select, text
from sqlalchemy.orm import Session

from stock_import.domain.enums import (
    OutboxEventType,
    ReportStatus,
    UploadStatus,
    can_transition_upload,
)
from stock_import.domain.exceptions import (
    InvalidStateError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitError,
    StorageError,
)
from stock_import.infrastructure.db.models import OutboxEvent, Report, UploadSession
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.logging import get_logger
from stock_import.settings import Settings

logger = get_logger(__name__)

ACTIVE_UPLOAD_STATUSES = (
    UploadStatus.INITIATED,
    UploadStatus.UPLOADING,
    UploadStatus.FINALIZING,
)
CONTENT_UPLOAD_STATUSES = (
    UploadStatus.INITIATED,
    UploadStatus.UPLOADING,
)
EXPIRE_UPLOAD_STATUSES = (
    UploadStatus.INITIATED,
    UploadStatus.UPLOADING,
)

_MULTIPART_CLIENT_ERRORS = {
    "InvalidPart",
    "InvalidPartOrder",
    "EntityTooSmall",
    "InvalidArgument",
}


def safe_filename(name: str) -> str:
    base = PurePosixPath(name.replace("\\", "/")).name
    base = base.replace("\x00", "").strip()
    if not base or base in {".", ".."}:
        return "report.csv"
    return base[:255]


def _normalize_etag(etag: str) -> str:
    value = etag.strip()
    if value.startswith('"') and value.endswith('"') and len(value) >= 2:
        return value
    return f'"{value}"'


def validate_complete_parts(
    parts: list[dict],
    *,
    parts_count: int,
    part_size_bytes: int,
    declared_size_bytes: int | None,
) -> list[dict]:
    if not parts:
        raise InvalidStateError("нужно передать список частей multipart")
    numbers = [int(item["part_number"]) for item in parts]
    if len(numbers) != len(set(numbers)):
        raise InvalidStateError("номера частей должны быть уникальными")
    if any(number < 1 or number > parts_count for number in numbers):
        raise InvalidStateError("номер части вне допустимого диапазона")
    expected_numbers = set(range(1, max(numbers) + 1))
    if set(numbers) != expected_numbers:
        raise InvalidStateError("список частей должен быть непрерывным начиная с 1")
    if declared_size_bytes:
        expected_count = max(1, math.ceil(declared_size_bytes / part_size_bytes))
        if len(numbers) != expected_count:
            raise InvalidStateError(
                f"ожидается {expected_count} частей для объявленного размера, "
                f"получено {len(numbers)}"
            )
    return [
        {"PartNumber": item["part_number"], "ETag": _normalize_etag(item["etag"])}
        for item in sorted(parts, key=lambda item: item["part_number"])
    ]


class LimitedReader:
    def __init__(self, raw: BinaryIO, max_bytes: int) -> None:
        self._raw = raw
        self._max_bytes = max_bytes
        self.total = 0

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            size = 1024 * 1024
        chunk = self._raw.read(size)
        if not chunk:
            return b""
        self.total += len(chunk)
        if self.total > self._max_bytes:
            raise PayloadTooLargeError(
                f"загрузка превышает максимальный размер {self._max_bytes} байт"
            )
        return chunk


class UploadService:
    def __init__(self, session: Session, storage: ObjectStorage, settings: Settings) -> None:
        self.session = session
        self.storage = storage
        self.settings = settings

    def _get_session(self, upload_id: uuid.UUID) -> UploadSession:
        upload = self.session.get(UploadSession, upload_id)
        if upload is None:
            raise NotFoundError("сессия загрузки не найдена")
        return upload

    def _lock_session(self, upload_id: uuid.UUID) -> UploadSession:
        upload = self.session.scalar(
            select(UploadSession).where(UploadSession.id == upload_id).with_for_update()
        )
        if upload is None:
            raise NotFoundError("сессия загрузки не найдена")
        return upload

    def _set_status(self, upload: UploadSession, target: UploadStatus) -> None:
        current = UploadStatus(upload.status)
        if current == target:
            return
        if not can_transition_upload(current, target):
            raise InvalidStateError(f"нельзя перевести загрузку из {current} в {target}")
        upload.status = target
        upload.updated_at = datetime.now(UTC)

    def _completed_report(self, upload: UploadSession) -> Report | None:
        if upload.status == UploadStatus.COMPLETED and upload.report_id:
            report = self.session.get(Report, upload.report_id)
            if report is None:
                raise NotFoundError("отчёт не найден")
            return report
        return None

    def _is_multipart_finalize(self, upload: UploadSession) -> bool:
        return upload.multipart_upload_id is not None

    def _reserve(self, upload: UploadSession) -> None:
        if upload.reserved_report_id is None:
            upload.reserved_report_id = uuid.uuid4()
        if not upload.final_object_key:
            upload.final_object_key = f"reports/{upload.reserved_report_id}/original.csv"
        if upload.status != UploadStatus.FINALIZING:
            self._set_status(upload, UploadStatus.FINALIZING)
        upload.updated_at = datetime.now(UTC)

    def _ensure_content_mutable(self, upload: UploadSession) -> None:
        if datetime.now(UTC) >= upload.expires_at:
            self._set_status(upload, UploadStatus.EXPIRED)
            raise InvalidStateError("срок сессии загрузки истёк")
        if upload.status == UploadStatus.FINALIZING:
            raise InvalidStateError("нельзя менять содержимое во время финализации")
        if upload.status not in {status.value for status in CONTENT_UPLOAD_STATUSES}:
            raise InvalidStateError(f"сессия загрузки в статусе {upload.status}")

    def _require_finalizing_resume(
        self, upload: UploadSession, *, expect_multipart: bool
    ) -> Report | None:
        existing = self._completed_report(upload)
        if existing is not None:
            return existing
        if upload.status != UploadStatus.FINALIZING:
            raise InvalidStateError(
                f"нельзя продолжить финализацию: сессия в статусе {upload.status}"
            )
        if self._is_multipart_finalize(upload) != expect_multipart:
            raise InvalidStateError("нельзя сменить способ загрузки во время финализации")
        return None

    def create_session(
        self,
        filename: str,
        size_bytes: int,
        content_type: str = "text/csv",
    ) -> UploadSession:
        if size_bytes > self.settings.max_upload_bytes:
            raise PayloadTooLargeError("объявленный размер файла превышает лимит 1 ГиБ")
        if size_bytes <= 0:
            raise PayloadTooLargeError("объявленный размер файла должен быть больше 0")

        active = self.session.scalar(
            select(func.count())
            .select_from(UploadSession)
            .where(
                UploadSession.status.in_(ACTIVE_UPLOAD_STATUSES),
                UploadSession.expires_at > datetime.now(UTC),
            )
        )
        if (active or 0) >= self.settings.max_active_upload_sessions:
            raise RateLimitError("слишком много активных сессий загрузки")

        upload_id = uuid.uuid4()
        part_size = self.settings.part_size_bytes
        parts_count = max(1, math.ceil(size_bytes / part_size))
        upload = UploadSession(
            id=upload_id,
            status=UploadStatus.INITIATED,
            original_filename=safe_filename(filename),
            content_type=content_type or "text/csv",
            declared_size_bytes=size_bytes,
            part_size_bytes=part_size,
            parts_count=parts_count,
            incoming_key=f"incoming/{upload_id}",
            expires_at=datetime.now(UTC)
            + timedelta(seconds=self.settings.upload_session_ttl_seconds),
        )
        self.session.add(upload)
        self.session.flush()
        logger.info(
            "upload_session_created",
            upload_id=str(upload.id),
            stage="upload.create",
            status=upload.status,
        )
        return upload

    def create_part_urls(self, upload_id: uuid.UUID, part_numbers: list[int]) -> dict:
        upload = self._lock_session(upload_id)
        self._ensure_content_mutable(upload)
        if not part_numbers:
            raise InvalidStateError("список part_numbers не должен быть пустым")
        if any(number < 1 or number > upload.parts_count for number in part_numbers):
            raise InvalidStateError("номер части вне допустимого диапазона")
        if len(part_numbers) != len(set(part_numbers)):
            raise InvalidStateError("номера частей должны быть уникальными")
        if upload.multipart_upload_id is None:
            upload.multipart_upload_id = self.storage.create_multipart(
                upload.incoming_key, upload.content_type
            )
        self._set_status(upload, UploadStatus.UPLOADING)
        expires_at = datetime.now(UTC) + timedelta(seconds=self.settings.presigned_ttl_seconds)
        parts = []
        for number in sorted(set(part_numbers)):
            url = self.storage.presign_upload_part(
                upload.incoming_key, upload.multipart_upload_id, number
            )
            parts.append({"part_number": number, "url": url, "expires_at": expires_at})
        logger.info(
            "upload_parts_presigned",
            upload_id=str(upload.id),
            stage="upload.parts",
            status=upload.status,
            parts=len(parts),
        )
        return {"upload_id": upload.id, "parts": parts}

    def complete(self, upload_id: uuid.UUID, parts: list[dict]) -> Report:
        upload = self._lock_session(upload_id)
        existing = self._completed_report(upload)
        if existing is not None:
            return existing
        payload = validate_complete_parts(
            parts,
            parts_count=upload.parts_count,
            part_size_bytes=upload.part_size_bytes,
            declared_size_bytes=upload.declared_size_bytes,
        )
        if upload.status == UploadStatus.FINALIZING:
            existing = self._require_finalizing_resume(upload, expect_multipart=True)
            if existing is not None:
                return existing
            return self._finish_multipart(upload, payload)

        self._ensure_content_mutable(upload)
        if upload.multipart_upload_id is None:
            raise InvalidStateError("multipart-загрузка ещё не начата")
        self._reserve(upload)
        self.session.flush()
        self.session.commit()

        upload = self._lock_session(upload_id)
        existing = self._require_finalizing_resume(upload, expect_multipart=True)
        if existing is not None:
            return existing
        return self._finish_multipart(upload, payload)

    def upload_stream(self, upload_id: uuid.UUID, fileobj: BinaryIO) -> Report:
        upload = self._lock_session(upload_id)
        existing = self._completed_report(upload)
        if existing is not None:
            return existing
        if upload.status == UploadStatus.FINALIZING:
            existing = self._require_finalizing_resume(upload, expect_multipart=False)
            if existing is not None:
                return existing
            return self._finish_stream(upload, fileobj)

        self._ensure_content_mutable(upload)
        if upload.multipart_upload_id:
            self.storage.abort_multipart(upload.incoming_key, upload.multipart_upload_id)
            upload.multipart_upload_id = None
        self._set_status(upload, UploadStatus.UPLOADING)
        self._reserve(upload)
        self.session.flush()
        self.session.commit()

        upload = self._lock_session(upload_id)
        existing = self._require_finalizing_resume(upload, expect_multipart=False)
        if existing is not None:
            return existing
        return self._finish_stream(upload, fileobj)

    def _finish_multipart(self, upload: UploadSession, payload: list[dict]) -> Report:
        self._complete_multipart(upload, payload)
        report = self._finalize_object(upload)
        self._commit_report_and_cleanup(upload)
        return report

    def _finish_stream(self, upload: UploadSession, fileobj: BinaryIO) -> Report:
        try:
            size_bytes, _version = self.storage.head_object(upload.incoming_key)
            reuse_incoming = size_bytes == upload.declared_size_bytes
        except NotFoundError:
            reuse_incoming = False
        if not reuse_incoming:
            self.storage.upload_fileobj(
                upload.incoming_key,
                LimitedReader(fileobj, self.settings.max_upload_bytes),
                upload.content_type,
            )
        report = self._finalize_object(upload)
        self._commit_report_and_cleanup(upload)
        return report

    def _commit_report_and_cleanup(self, upload: UploadSession) -> None:
        incoming_key = upload.incoming_key
        self.session.commit()
        if self._delete_incoming_quietly(incoming_key, upload.id):
            upload.incoming_cleaned_at = datetime.now(UTC)
            self.session.commit()

    def abort(self, upload_id: uuid.UUID) -> UploadSession:
        upload = self._lock_session(upload_id)
        if upload.status in {UploadStatus.ABORTED, UploadStatus.EXPIRED}:
            return upload
        if upload.status == UploadStatus.COMPLETED:
            raise InvalidStateError("завершённую загрузку нельзя отменить")
        if upload.status == UploadStatus.FINALIZING:
            raise InvalidStateError("нельзя отменить сессию во время финализации")
        if upload.multipart_upload_id:
            self.storage.abort_multipart(upload.incoming_key, upload.multipart_upload_id)
        self._delete_incoming_quietly(upload.incoming_key, upload.id)
        if upload.final_object_key and upload.report_id is None:
            self._delete_incoming_quietly(upload.final_object_key, upload.id)
        self._set_status(upload, UploadStatus.ABORTED)
        logger.info(
            "upload_aborted", upload_id=str(upload.id), stage="upload.abort", status=upload.status
        )
        return upload

    def expire_stale(self) -> int:
        now = datetime.now(UTC)
        grace_cutoff = now - timedelta(seconds=self.settings.finalizing_grace_seconds)
        stale = self.session.scalars(
            select(UploadSession)
            .where(
                or_(
                    (UploadSession.status.in_(EXPIRE_UPLOAD_STATUSES))
                    & (UploadSession.expires_at <= now),
                    (UploadSession.status == UploadStatus.FINALIZING)
                    & (UploadSession.updated_at <= grace_cutoff),
                )
            )
            .with_for_update(skip_locked=True)
        ).all()
        for upload in stale:
            if upload.multipart_upload_id:
                try:
                    self.storage.abort_multipart(upload.incoming_key, upload.multipart_upload_id)
                except Exception:
                    logger.info("expire_abort_failed", upload_id=str(upload.id))
            self._delete_incoming_quietly(upload.incoming_key, upload.id)
            if upload.final_object_key and upload.report_id is None:
                self._delete_incoming_quietly(upload.final_object_key, upload.id)
            upload.status = UploadStatus.EXPIRED
            upload.updated_at = now
        self.cleanup_completed_incoming()
        return len(stale)

    def cleanup_completed_incoming(self) -> int:
        completed = self.session.scalars(
            select(UploadSession)
            .where(
                UploadSession.status == UploadStatus.COMPLETED,
                UploadSession.incoming_cleaned_at.is_(None),
            )
            .with_for_update(skip_locked=True)
        ).all()
        count = 0
        now = datetime.now(UTC)
        for upload in completed:
            if self._delete_incoming_quietly(upload.incoming_key, upload.id):
                upload.incoming_cleaned_at = now
                count += 1
        return count

    def _complete_multipart(self, upload: UploadSession, payload: list[dict]) -> None:
        assert upload.multipart_upload_id is not None
        try:
            uploaded = self.storage.list_parts(upload.incoming_key, upload.multipart_upload_id)
        except StorageError as exc:
            if exc.storage_code == "NoSuchUpload":
                self.storage.head_object(upload.incoming_key)
                return
            raise
        self._assert_uploaded_parts(payload, uploaded)
        try:
            self.storage.complete_multipart(
                upload.incoming_key, upload.multipart_upload_id, payload
            )
        except StorageError as exc:
            if exc.storage_code in _MULTIPART_CLIENT_ERRORS:
                raise InvalidStateError(f"нельзя завершить multipart: {exc.storage_code}") from exc
            if exc.storage_code == "NoSuchUpload":
                self.storage.head_object(upload.incoming_key)
                return
            raise

    def _assert_uploaded_parts(self, payload: list[dict], uploaded: list[dict]) -> None:
        by_number = {int(item["PartNumber"]): item for item in uploaded}
        payload_numbers = {int(item["PartNumber"]) for item in payload}
        if by_number.keys() != payload_numbers:
            raise InvalidStateError("набор загруженных частей не совпадает с переданным списком")
        for item in payload:
            number = int(item["PartNumber"])
            actual = by_number[number]
            if _normalize_etag(str(actual["ETag"])) != _normalize_etag(str(item["ETag"])):
                raise InvalidStateError(f"ETag части {number} не совпадает с загруженной")

    def _delete_incoming_quietly(self, key: str, upload_id: uuid.UUID) -> bool:
        try:
            self.storage.delete_object(key)
            return True
        except Exception:
            logger.info("incoming_cleanup_skipped", upload_id=str(upload_id), key=key)
            return False

    def _fail_finalize(self, upload: UploadSession, error: Exception) -> NoReturn:
        incoming_key = upload.incoming_key
        final_key = upload.final_object_key if upload.report_id is None else None
        self._set_status(upload, UploadStatus.ABORTED)
        self.session.flush()
        self.session.commit()
        self._delete_incoming_quietly(incoming_key, upload.id)
        if final_key:
            self._delete_incoming_quietly(final_key, upload.id)
        raise error

    def _finalize_object(self, upload: UploadSession) -> Report:
        if upload.reserved_report_id is None or not upload.final_object_key:
            self._reserve(upload)
            self.session.flush()

        report_id = upload.reserved_report_id
        object_key = upload.final_object_key
        assert report_id is not None
        assert object_key is not None

        existing = self.session.get(Report, report_id)
        if existing is not None:
            upload.report_id = existing.id
            upload.actual_size_bytes = existing.size_bytes
            self._set_status(upload, UploadStatus.COMPLETED)
            return existing

        size_bytes, _version = self.storage.head_object(upload.incoming_key)
        if size_bytes > self.settings.max_upload_bytes:
            self._fail_finalize(
                upload, PayloadTooLargeError("загруженный объект превышает лимит 1 ГиБ")
            )
        if size_bytes <= 0:
            self._fail_finalize(upload, InvalidStateError("загруженный объект пустой"))
        if upload.declared_size_bytes is not None and size_bytes != upload.declared_size_bytes:
            self._fail_finalize(
                upload,
                InvalidStateError(
                    f"фактический размер {size_bytes} не совпадает с объявленным "
                    f"{upload.declared_size_bytes}"
                ),
            )

        try:
            dest_size, version = self.storage.head_object(object_key, version_id=None)
        except NotFoundError:
            dest_size, version = self.storage.copy_object(
                upload.incoming_key, object_key, source_version=None
            )
        if dest_size != size_bytes:
            self._fail_finalize(
                upload, InvalidStateError("размер скопированного объекта не совпадает с исходным")
            )

        self.session.execute(
            text("SELECT pg_advisory_xact_lock(:lock_id)"),
            {"lock_id": self.settings.finalize_lock_id},
        )
        apply_sequence = self.session.execute(
            text("SELECT nextval('report_apply_seq')")
        ).scalar_one()
        now = datetime.now(UTC)
        report = Report(
            id=report_id,
            apply_sequence=apply_sequence,
            original_filename=upload.original_filename,
            object_key=object_key,
            object_version=version,
            size_bytes=dest_size,
            status=ReportStatus.PENDING,
            last_enqueued_at=now,
        )
        self.session.add(report)
        self.session.add(
            OutboxEvent(
                event_type=OutboxEventType.REPORT_UPLOADED,
                payload={"report_id": str(report_id)},
            )
        )
        upload.report_id = report_id
        upload.actual_size_bytes = dest_size
        self._set_status(upload, UploadStatus.COMPLETED)
        self.session.flush()
        logger.info(
            "upload_completed",
            upload_id=str(upload.id),
            report_id=str(report.id),
            stage="upload.complete",
            status=upload.status,
            size_bytes=dest_size,
        )
        return report
