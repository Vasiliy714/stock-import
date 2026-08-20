from __future__ import annotations

import io
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.orm import Session, selectinload

from stock_import.application.processing import (
    ReportProcessor,
    recover_stale_reports,
    requeue_stuck_pending,
)
from stock_import.application.uploads import UploadService
from stock_import.domain.enums import OutboxEventType, ReportStatus, UploadStatus
from stock_import.domain.exceptions import TransientError
from stock_import.infrastructure.db.models import OutboxEvent, Report, Stock, UploadSession
from stock_import.infrastructure.db.session import SessionLocal
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.main import create_app
from stock_import.settings import get_settings
from tests.conftest import EXAMPLES, requires_infra

pytestmark = [pytest.mark.integration, requires_infra]


@pytest.fixture
def client(db: Session) -> Iterator[TestClient]:
    with TestClient(create_app()) as test_client:
        yield test_client


@pytest.fixture
def db() -> Iterator[Session]:
    database = make_url(get_settings().database_url).database or ""
    assert database.endswith("_test"), f"отказ очищать базу {database!r}"
    session = SessionLocal()
    session.execute(
        text(
            """
            TRUNCATE report_rows, report_errors, stocks, products, warehouses,
                     outbox_events, upload_sessions, reports
            RESTART IDENTITY CASCADE
            """
        )
    )
    session.commit()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture
def storage() -> ObjectStorage:
    return ObjectStorage(get_settings())


def _example(name: str) -> bytes:
    return (EXAMPLES / name).read_bytes()


def _create_and_upload(client: TestClient, content: bytes, filename: str = "report.csv") -> UUID:
    created = client.post(
        "/api/v1/uploads",
        json={"filename": filename, "size_bytes": len(content), "content_type": "text/csv"},
    )
    assert created.status_code == 201, created.text
    upload_id = created.json()["upload_id"]
    uploaded = client.put(
        f"/api/v1/uploads/{upload_id}/content",
        files={"file": (filename, io.BytesIO(content), "text/csv")},
    )
    assert uploaded.status_code == 200, uploaded.text
    return UUID(uploaded.json()["report_id"])


def _process(db: Session, storage: ObjectStorage, report_id: UUID) -> str:
    return ReportProcessor(db, storage, get_settings()).process(report_id)


def _stock_map(db: Session) -> dict[tuple[str, str], int]:
    rows = db.scalars(
        select(Stock).options(selectinload(Stock.warehouse), selectinload(Stock.product))
    ).all()
    return {(item.warehouse.code, item.product.sku): int(item.quantity) for item in rows}


def test_successful_import(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))
    assert _process(db, storage, report_id) == "completed"
    report = client.get(f"/api/v1/reports/{report_id}").json()
    assert report["status"] == "completed"
    assert report["rows_count"] == 3
    assert report["created_count"] == 3
    assert report["updated_count"] == 0
    assert report["zeroed_count"] == 0
    assert _stock_map(db) == {
        ("MSK-1", "A-001"): 10,
        ("MSK-1", "A-002"): 20,
        ("SPB-1", "A-001"): 5,
    }


def test_utf8_bom(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("bom.csv"), "bom.csv")
    assert _process(db, storage, report_id) == "completed"
    assert _stock_map(db)[("MSK-1", "A-001")] == 10


def test_missing_columns(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("missing_columns.csv"))
    assert _process(db, storage, report_id) == "failed"
    report = client.get(f"/api/v1/reports/{report_id}").json()
    assert report["status"] == "failed"
    errors = client.get(f"/api/v1/reports/{report_id}/errors").json()
    assert errors["total"] >= 1
    assert any("отсутствуют обязательные колонки" in item["message"] for item in errors["items"])
    assert _stock_map(db) == {}


def test_empty_fields(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("empty_fields.csv"))
    assert _process(db, storage, report_id) == "failed"
    errors = client.get(f"/api/v1/reports/{report_id}/errors").json()
    fields = {item["field"] for item in errors["items"]}
    assert "warehouse_name" in fields
    assert "warehouse_code" in fields
    assert _stock_map(db) == {}


def test_invalid_quantity(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("invalid_quantity.csv"))
    assert _process(db, storage, report_id) == "failed"
    errors = client.get(f"/api/v1/reports/{report_id}/errors").json()
    assert any(item["field"] == "quantity" for item in errors["items"])
    assert _stock_map(db) == {}


def test_duplicates(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("duplicates.csv"))
    assert _process(db, storage, report_id) == "failed"
    errors = client.get(f"/api/v1/reports/{report_id}/errors").json()
    assert any("дубликат" in item["message"] for item in errors["items"])


def test_name_conflicts(client: TestClient, db: Session, storage: ObjectStorage) -> None:
    report_id = _create_and_upload(client, _example("name_conflict.csv"))
    assert _process(db, storage, report_id) == "failed"
    messages = [
        item["message"]
        for item in client.get(f"/api/v1/reports/{report_id}/errors").json()["items"]
    ]
    assert any("warehouse_name" in message for message in messages)
    assert any("product_name" in message for message in messages)


def test_create_update_and_zero_only_present_warehouses(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    seed = (
        "warehouse_code,warehouse_name,sku,product_name,quantity\n"
        "MSK-1,Склад Москва,A-001,Клавиатура,12\n"
        "MSK-1,Склад Москва,A-002,Мышь,25\n"
        "MSK-1,Склад Москва,A-003,Коврик,4\n"
        "SPB-1,Склад Санкт-Петербург,A-001,Клавиатура,5\n"
        "SPB-1,Склад Санкт-Петербург,A-004,Кабель,9\n"
    ).encode()
    first = _create_and_upload(client, seed, "seed.csv")
    assert _process(db, storage, first) == "completed"
    second = _create_and_upload(client, _example("update_and_zero.csv"), "second.csv")
    assert _process(db, storage, second) == "completed"
    report = client.get(f"/api/v1/reports/{second}").json()
    assert report["created_count"] == 0
    assert report["updated_count"] == 2
    assert report["zeroed_count"] == 1
    assert _stock_map(db) == {
        ("MSK-1", "A-001"): 10,
        ("MSK-1", "A-002"): 20,
        ("MSK-1", "A-003"): 0,
        ("SPB-1", "A-001"): 5,
        ("SPB-1", "A-004"): 9,
    }


def test_other_warehouses_are_preserved(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    first = _create_and_upload(client, _example("success.csv"))
    _process(db, storage, first)
    # Добавляем SKU на MSK-1, который второй снимок должен обнулить; SPB не трогаем.
    extra = (
        "warehouse_code,warehouse_name,sku,product_name,quantity\n"
        "MSK-1,Склад Москва,A-001,Клавиатура,12\n"
        "MSK-1,Склад Москва,A-002,Мышь,25\n"
        "MSK-1,Склад Москва,A-003,Коврик,4\n"
        "SPB-1,Склад Санкт-Петербург,A-001,Клавиатура,5\n"
        "SPB-1,Склад Санкт-Петербург,A-004,Кабель,9\n"
    ).encode()
    seed = _create_and_upload(client, extra, "seed.csv")
    _process(db, storage, seed)
    second = _create_and_upload(client, _example("update_and_zero.csv"))
    _process(db, storage, second)
    stocks = _stock_map(db)
    assert stocks[("MSK-1", "A-001")] == 10
    assert stocks[("MSK-1", "A-003")] == 0
    assert stocks[("SPB-1", "A-001")] == 5
    assert stocks[("SPB-1", "A-004")] == 9


def test_rollback_on_validation_error(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    first = _create_and_upload(client, _example("success.csv"))
    _process(db, storage, first)
    before = _stock_map(db)
    failed = _create_and_upload(client, _example("duplicates.csv"))
    assert _process(db, storage, failed) == "failed"
    db.expire_all()
    assert _stock_map(db) == before


def test_task_redelivery_does_not_reapply(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))
    assert _process(db, storage, report_id) == "completed"
    stocks = _stock_map(db)
    assert _process(db, storage, report_id) == "already_completed"
    db.expire_all()
    assert _stock_map(db) == stocks


def test_repeat_complete_is_idempotent(client: TestClient, db: Session) -> None:
    content = _example("success.csv")
    created = client.post(
        "/api/v1/uploads", json={"filename": "ok.csv", "size_bytes": len(content)}
    )
    upload_id = created.json()["upload_id"]
    first = client.put(
        f"/api/v1/uploads/{upload_id}/content",
        files={"file": ("ok.csv", io.BytesIO(content), "text/csv")},
    )
    second = client.put(
        f"/api/v1/uploads/{upload_id}/content",
        files={"file": ("ok.csv", io.BytesIO(content), "text/csv")},
    )
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["report_id"] == second.json()["report_id"]


def test_two_competing_reports_apply_in_upload_order(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    first_csv = (
        "warehouse_code,warehouse_name,sku,product_name,quantity\n"
        "MSK-1,Склад Москва,A-001,Клавиатура,10\n"
    ).encode()
    second_csv = (
        "warehouse_code,warehouse_name,sku,product_name,quantity\n"
        "MSK-1,Склад Москва,A-001,Клавиатура,99\n"
    ).encode()
    first_id = _create_and_upload(client, first_csv, "first.csv")
    second_id = _create_and_upload(client, second_csv, "second.csv")
    with pytest.raises(TransientError):
        _process(db, storage, second_id)
    assert _process(db, storage, first_id) == "completed"
    assert _process(db, storage, second_id) == "completed"
    assert _stock_map(db)[("MSK-1", "A-001")] == 99


def test_declared_size_too_large(client: TestClient, db: Session) -> None:
    response = client.post(
        "/api/v1/uploads",
        json={"filename": "huge.csv", "size_bytes": 2 * 1024 * 1024 * 1024},
    )
    assert response.status_code == 413


def test_minio_error_during_processing(
    client: TestClient, db: Session, storage: ObjectStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))

    def boom(_key: str, version_id: str | None = None):
        raise storage._wrap(RuntimeError("minio down"))

    monkeypatch.setattr(storage, "open_stream", boom)
    with pytest.raises(TransientError):
        _process(db, storage, report_id)
    report = client.get(f"/api/v1/reports/{report_id}").json()
    assert report["status"] == "pending"


def test_unexpected_processing_error_marks_failed(
    client: TestClient, db: Session, storage: ObjectStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))

    def boom(*_args, **_kwargs):
        raise RuntimeError("copy failed")

    monkeypatch.setattr(
        "stock_import.application.processing.stream_csv_to_staging",
        boom,
    )
    assert _process(db, storage, report_id) == "failed"
    body = client.get(f"/api/v1/reports/{report_id}").json()
    assert body["status"] == "failed"
    assert body["technical_error"]


def test_download_original_failed_report(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    report_id = _create_and_upload(client, _example("duplicates.csv"), "broken.csv")
    assert _process(db, storage, report_id) == "failed"
    response = client.get(f"/api/v1/reports/{report_id}/download")
    assert response.status_code == 200
    body = response.json()
    assert body["url"].startswith("http://")
    assert "broken.csv" in body["url"] or "original.csv" in body["url"] or "reports/" in body["url"]


def test_pagination_and_stock_filters(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    report_id = _create_and_upload(client, _example("multi_warehouse.csv"))
    _process(db, storage, report_id)
    warehouses = client.get("/api/v1/warehouses", params={"limit": 1, "offset": 0}).json()
    assert warehouses["total"] == 3
    assert len(warehouses["items"]) == 1
    products = client.get("/api/v1/products", params={"limit": 1}).json()
    assert products["total"] == 3
    stocks = client.get("/api/v1/stocks", params={"warehouse_code": "KZN-1"}).json()
    assert stocks["total"] == 1
    assert stocks["items"][0]["sku"] == "B-100"
    filtered = client.get("/api/v1/stocks", params={"sku": "A-001"}).json()
    assert filtered["total"] == 2
    reports = client.get("/api/v1/reports", params={"limit": 1}).json()
    assert reports["total"] == 1
    assert len(reports["items"]) == 1


def test_abort_upload(client: TestClient, db: Session) -> None:
    created = client.post("/api/v1/uploads", json={"filename": "x.csv", "size_bytes": 10})
    upload_id = created.json()["upload_id"]
    aborted = client.post(f"/api/v1/uploads/{upload_id}/abort")
    assert aborted.status_code == 200
    assert aborted.json()["status"] == "aborted"
    again = client.post(f"/api/v1/uploads/{upload_id}/abort")
    assert again.json()["status"] == "aborted"


def test_create_upload_requires_size(client: TestClient, db: Session) -> None:
    response = client.post("/api/v1/uploads", json={"filename": "x.csv"})
    assert response.status_code == 422


def _force_finalizing(db: Session, upload_id: UUID, *, multipart: bool) -> None:
    upload = db.get(UploadSession, upload_id)
    assert upload is not None
    reserved = uuid4()
    upload.status = UploadStatus.FINALIZING
    upload.reserved_report_id = reserved
    upload.final_object_key = f"reports/{reserved}/original.csv"
    upload.multipart_upload_id = "multipart-in-progress" if multipart else None
    upload.updated_at = datetime.now(UTC)
    db.commit()


def test_finalizing_rejects_new_parts_and_abort(client: TestClient, db: Session) -> None:
    created = client.post("/api/v1/uploads", json={"filename": "x.csv", "size_bytes": 10})
    upload_id = UUID(created.json()["upload_id"])
    _force_finalizing(db, upload_id, multipart=True)
    parts = client.post(
        f"/api/v1/uploads/{upload_id}/parts",
        json={"part_numbers": [1]},
    )
    assert parts.status_code == 409
    assert "финализац" in parts.json()["message"]
    aborted = client.post(f"/api/v1/uploads/{upload_id}/abort")
    assert aborted.status_code == 409
    db.expire_all()
    stored = db.get(UploadSession, upload_id)
    assert stored is not None
    assert stored.status == UploadStatus.FINALIZING
    assert stored.multipart_upload_id == "multipart-in-progress"


def test_finalizing_rejects_switching_to_stream(client: TestClient, db: Session) -> None:
    content = _example("success.csv")
    created = client.post(
        "/api/v1/uploads",
        json={"filename": "ok.csv", "size_bytes": len(content)},
    )
    upload_id = UUID(created.json()["upload_id"])
    _force_finalizing(db, upload_id, multipart=True)
    uploaded = client.put(
        f"/api/v1/uploads/{upload_id}/content",
        files={"file": ("ok.csv", io.BytesIO(content), "text/csv")},
    )
    assert uploaded.status_code == 409
    assert "способ загрузки" in uploaded.json()["message"]
    db.expire_all()
    stored = db.get(UploadSession, upload_id)
    assert stored is not None
    assert stored.status == UploadStatus.FINALIZING
    assert stored.multipart_upload_id == "multipart-in-progress"


def test_complete_rejects_duplicate_part_numbers(client: TestClient, db: Session) -> None:
    created = client.post("/api/v1/uploads", json={"filename": "x.csv", "size_bytes": 10})
    upload_id = created.json()["upload_id"]
    response = client.post(
        f"/api/v1/uploads/{upload_id}/complete",
        json={
            "parts": [
                {"part_number": 1, "etag": "aaa"},
                {"part_number": 1, "etag": "bbb"},
            ]
        },
    )
    assert response.status_code == 409
    assert "уникальн" in response.json()["message"]


def test_declared_size_mismatch_is_rejected(client: TestClient, db: Session) -> None:
    content = _example("success.csv")
    created = client.post(
        "/api/v1/uploads",
        json={"filename": "ok.csv", "size_bytes": len(content) + 40, "content_type": "text/csv"},
    )
    upload_id = created.json()["upload_id"]
    uploaded = client.put(
        f"/api/v1/uploads/{upload_id}/content",
        files={"file": ("ok.csv", io.BytesIO(content), "text/csv")},
    )
    assert uploaded.status_code == 409
    assert "не совпадает" in uploaded.json()["message"]
    db.expire_all()
    stored = db.get(UploadSession, UUID(upload_id))
    assert stored is not None
    assert stored.status == UploadStatus.ABORTED


def test_exhausted_attempts_mark_failed(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))
    report = db.get(Report, report_id)
    assert report is not None
    report.processing_attempts = get_settings().max_processing_attempts
    db.commit()
    assert _process(db, storage, report_id) == "failed"
    db.expire_all()
    stored = db.get(Report, report_id)
    assert stored is not None
    assert stored.status == ReportStatus.FAILED
    assert stored.technical_error == "исчерпаны попытки обработки"


def test_exhausted_attempts_skip_active_processing(
    client: TestClient, db: Session, storage: ObjectStorage
) -> None:
    report_id = _create_and_upload(client, _example("success.csv"))
    report = db.get(Report, report_id)
    assert report is not None
    report.status = ReportStatus.PROCESSING
    report.processing_attempts = get_settings().max_processing_attempts
    report.processing_lease_until = datetime.now(UTC) + timedelta(minutes=10)
    db.commit()
    assert _process(db, storage, report_id) == "skipped"
    db.expire_all()
    stored = db.get(Report, report_id)
    assert stored is not None
    assert stored.status == ReportStatus.PROCESSING


def test_expire_skips_fresh_finalizing(db: Session, storage: ObjectStorage) -> None:
    settings = get_settings()
    now = datetime.now(UTC)
    reserved = uuid4()
    upload = UploadSession(
        id=uuid4(),
        status=UploadStatus.FINALIZING,
        original_filename="x.csv",
        content_type="text/csv",
        declared_size_bytes=10,
        part_size_bytes=settings.part_size_bytes,
        parts_count=1,
        incoming_key=f"incoming/{uuid4()}",
        final_object_key=f"reports/{reserved}/original.csv",
        reserved_report_id=reserved,
        multipart_upload_id="still-running",
        expires_at=now - timedelta(seconds=5),
        updated_at=now,
    )
    db.add(upload)
    db.commit()
    service = UploadService(db, storage, settings)
    assert service.expire_stale() == 0
    assert upload.status == UploadStatus.FINALIZING


def test_expire_stuck_finalizing(db: Session, storage: ObjectStorage) -> None:
    settings = get_settings()
    now = datetime.now(UTC)
    reserved = uuid4()
    upload = UploadSession(
        id=uuid4(),
        status=UploadStatus.FINALIZING,
        original_filename="x.csv",
        content_type="text/csv",
        declared_size_bytes=10,
        part_size_bytes=settings.part_size_bytes,
        parts_count=1,
        incoming_key=f"incoming/{uuid4()}",
        final_object_key=f"reports/{reserved}/original.csv",
        reserved_report_id=reserved,
        expires_at=now - timedelta(seconds=5),
        updated_at=now - timedelta(seconds=settings.finalizing_grace_seconds + 1),
    )
    db.add(upload)
    db.commit()
    service = UploadService(db, storage, settings)
    assert service.expire_stale() == 1
    assert upload.status == UploadStatus.EXPIRED


def test_requeue_stuck_pending_respects_last_enqueued_at(db: Session) -> None:
    settings = get_settings()
    now = datetime.now(UTC)
    fresh = Report(
        id=uuid4(),
        apply_sequence=90_001,
        original_filename="fresh.csv",
        object_key="reports/fresh/original.csv",
        size_bytes=10,
        status=ReportStatus.PENDING,
        last_enqueued_at=now,
        created_at=now - timedelta(seconds=settings.stale_pending_seconds + 10),
    )
    stale = Report(
        id=uuid4(),
        apply_sequence=90_002,
        original_filename="stale.csv",
        object_key="reports/stale/original.csv",
        size_bytes=10,
        status=ReportStatus.PENDING,
        last_enqueued_at=now - timedelta(seconds=settings.stale_pending_seconds + 10),
        created_at=now - timedelta(seconds=settings.stale_pending_seconds + 10),
    )
    db.add_all([fresh, stale])
    db.commit()
    assert requeue_stuck_pending(db, settings) == 1
    events = db.scalars(select(OutboxEvent).where(OutboxEvent.published_at.is_(None))).all()
    report_ids = {event.payload.get("report_id") for event in events}
    assert str(stale.id) in report_ids
    assert str(fresh.id) not in report_ids
    assert requeue_stuck_pending(db, settings) == 0


def test_recover_stale_reports_returns_to_pending(db: Session) -> None:
    settings = get_settings()
    now = datetime.now(UTC)
    report = Report(
        id=uuid4(),
        apply_sequence=90_003,
        original_filename="stale-processing.csv",
        object_key="reports/stale-processing/original.csv",
        size_bytes=10,
        status=ReportStatus.PROCESSING,
        processing_lease_until=now - timedelta(seconds=1),
        created_at=now - timedelta(minutes=10),
    )
    db.add(report)
    db.commit()
    assert recover_stale_reports(db, settings) == 1
    assert report.status == ReportStatus.PENDING
    events = db.scalars(
        select(OutboxEvent).where(
            OutboxEvent.event_type == OutboxEventType.REPORT_RETRY,
            OutboxEvent.published_at.is_(None),
        )
    ).all()
    assert any(event.payload.get("report_id") == str(report.id) for event in events)
