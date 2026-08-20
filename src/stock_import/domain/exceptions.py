class AppError(Exception):
    def __init__(self, message: str, *, code: str = "app_error") -> None:
        super().__init__(message)
        self.message = message
        self.code = code


class NotFoundError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="not_found")


class ConflictError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="conflict")


class ValidationFailedError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="validation_failed")


class PayloadTooLargeError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="payload_too_large")


class RateLimitError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="rate_limited")


class InvalidStateError(AppError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="invalid_state")


class TransientError(AppError):
    def __init__(self, message: str, *, retry_forever: bool = False) -> None:
        super().__init__(message, code="transient")
        self.retry_forever = retry_forever


class StorageError(TransientError):
    def __init__(self, message: str, *, storage_code: str | None = None) -> None:
        super().__init__(message)
        self.code = "storage_error"
        self.storage_code = storage_code


class SnapshotBlockedError(ValidationFailedError):
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.code = "snapshot_blocked"
