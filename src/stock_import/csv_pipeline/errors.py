from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class CsvIssue:
    row_number: int | None
    field: str | None
    message: str
    raw_data: str | None = None


class ErrorCollector:
    def __init__(self, max_stored: int) -> None:
        self.max_stored = max_stored
        self.items: list[CsvIssue] = []
        self.count = 0

    def add(
        self,
        message: str,
        *,
        row_number: int | None = None,
        field: str | None = None,
        raw_data: str | None = None,
    ) -> None:
        self.count += 1
        if len(self.items) < self.max_stored:
            self.items.append(
                CsvIssue(
                    row_number=row_number,
                    field=field,
                    message=message,
                    raw_data=_truncate(raw_data),
                )
            )

    @property
    def truncated(self) -> bool:
        return self.count > len(self.items)

    def extend(self, issues: list[CsvIssue]) -> None:
        for issue in issues:
            self.add(
                issue.message,
                row_number=issue.row_number,
                field=issue.field,
                raw_data=issue.raw_data,
            )


def _truncate(value: str | None, limit: int = 1024) -> str | None:
    if value is None:
        return None
    if len(value) <= limit:
        return value
    return value[:limit] + "…"
