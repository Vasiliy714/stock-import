from enum import StrEnum


class UploadStatus(StrEnum):
    INITIATED = "initiated"
    UPLOADING = "uploading"
    FINALIZING = "finalizing"
    COMPLETED = "completed"
    EXPIRED = "expired"
    ABORTED = "aborted"


class ReportStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class OutboxEventType(StrEnum):
    REPORT_UPLOADED = "report.uploaded"
    REPORT_RETRY = "report.retry"


UPLOAD_TRANSITIONS: dict[UploadStatus, frozenset[UploadStatus]] = {
    UploadStatus.INITIATED: frozenset(
        {
            UploadStatus.UPLOADING,
            UploadStatus.FINALIZING,
            UploadStatus.ABORTED,
            UploadStatus.EXPIRED,
        }
    ),
    UploadStatus.UPLOADING: frozenset(
        {
            UploadStatus.UPLOADING,
            UploadStatus.FINALIZING,
            UploadStatus.ABORTED,
            UploadStatus.EXPIRED,
        }
    ),
    UploadStatus.FINALIZING: frozenset(
        {
            UploadStatus.COMPLETED,
            UploadStatus.ABORTED,
            UploadStatus.EXPIRED,
        }
    ),
    UploadStatus.COMPLETED: frozenset(),
    UploadStatus.EXPIRED: frozenset(),
    UploadStatus.ABORTED: frozenset(),
}

REPORT_TRANSITIONS: dict[ReportStatus, frozenset[ReportStatus]] = {
    ReportStatus.PENDING: frozenset({ReportStatus.PROCESSING}),
    ReportStatus.PROCESSING: frozenset(
        {ReportStatus.COMPLETED, ReportStatus.FAILED, ReportStatus.PENDING}
    ),
    ReportStatus.COMPLETED: frozenset(),
    ReportStatus.FAILED: frozenset({ReportStatus.PENDING}),
}


def can_transition_upload(current: UploadStatus, target: UploadStatus) -> bool:
    return target in UPLOAD_TRANSITIONS[current]


def can_transition_report(current: ReportStatus, target: ReportStatus) -> bool:
    return target in REPORT_TRANSITIONS[current]
