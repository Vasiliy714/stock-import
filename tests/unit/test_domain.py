from stock_import.application.uploads import safe_filename
from stock_import.csv_pipeline.errors import ErrorCollector
from stock_import.csv_pipeline.normalize import is_valid_quantity, normalize_cell, normalize_header
from stock_import.domain.enums import (
    ReportStatus,
    UploadStatus,
    can_transition_report,
    can_transition_upload,
)


def test_normalize_trims_whitespace_and_keeps_case() -> None:
    assert normalize_cell("  MSK-1  ") == "MSK-1"
    assert normalize_cell("msk-1") == "msk-1"
    assert normalize_header(" warehouse_code ") == "warehouse_code"


def test_quantity_must_be_non_negative_integer() -> None:
    assert is_valid_quantity("0")
    assert is_valid_quantity("10")
    assert not is_valid_quantity("-1")
    assert not is_valid_quantity("1.5")
    assert not is_valid_quantity("10 ")
    assert not is_valid_quantity("+10")
    assert not is_valid_quantity("")


def test_error_collector_truncates() -> None:
    collector = ErrorCollector(max_stored=2)
    collector.add("one", row_number=1)
    collector.add("two", row_number=2)
    collector.add("three", row_number=3)
    assert collector.count == 3
    assert collector.truncated is True
    assert [item.message for item in collector.items] == ["one", "two"]


def test_upload_status_transitions_are_controlled() -> None:
    assert can_transition_upload(UploadStatus.INITIATED, UploadStatus.UPLOADING)
    assert can_transition_upload(UploadStatus.FINALIZING, UploadStatus.COMPLETED)
    assert not can_transition_upload(UploadStatus.FINALIZING, UploadStatus.UPLOADING)
    assert not can_transition_upload(UploadStatus.COMPLETED, UploadStatus.UPLOADING)
    assert not can_transition_upload(UploadStatus.ABORTED, UploadStatus.COMPLETED)


def test_report_status_transitions_are_controlled() -> None:
    assert can_transition_report(ReportStatus.PENDING, ReportStatus.PROCESSING)
    assert can_transition_report(ReportStatus.PROCESSING, ReportStatus.COMPLETED)
    assert can_transition_report(ReportStatus.PROCESSING, ReportStatus.FAILED)
    assert not can_transition_report(ReportStatus.COMPLETED, ReportStatus.PENDING)
    assert not can_transition_report(ReportStatus.FAILED, ReportStatus.COMPLETED)


def test_safe_filename_strips_paths() -> None:
    assert safe_filename("../../etc/passwd.csv") == "passwd.csv"
    assert safe_filename("C:\\uploads\\stocks.csv") == "stocks.csv"
    assert safe_filename("") == "report.csv"
