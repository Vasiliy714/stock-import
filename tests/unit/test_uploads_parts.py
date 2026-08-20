from __future__ import annotations

import pytest

from stock_import.application.uploads import validate_complete_parts
from stock_import.domain.exceptions import InvalidStateError


def test_validate_complete_parts_accepts_contiguous_parts() -> None:
    payload = validate_complete_parts(
        [{"part_number": 2, "etag": "b"}, {"part_number": 1, "etag": "a"}],
        parts_count=4,
        part_size_bytes=16,
        declared_size_bytes=None,
    )
    assert [item["PartNumber"] for item in payload] == [1, 2]
    assert payload[0]["ETag"] == '"a"'


def test_validate_complete_parts_rejects_duplicates() -> None:
    with pytest.raises(InvalidStateError, match="уникальн"):
        validate_complete_parts(
            [{"part_number": 1, "etag": "a"}, {"part_number": 1, "etag": "b"}],
            parts_count=2,
            part_size_bytes=16,
            declared_size_bytes=None,
        )


def test_validate_complete_parts_rejects_gaps() -> None:
    with pytest.raises(InvalidStateError, match="непрерывным"):
        validate_complete_parts(
            [{"part_number": 1, "etag": "a"}, {"part_number": 3, "etag": "c"}],
            parts_count=4,
            part_size_bytes=16,
            declared_size_bytes=None,
        )


def test_validate_complete_parts_checks_declared_size() -> None:
    with pytest.raises(InvalidStateError, match="ожидается 2 частей"):
        validate_complete_parts(
            [{"part_number": 1, "etag": "a"}],
            parts_count=4,
            part_size_bytes=8,
            declared_size_bytes=16,
        )
