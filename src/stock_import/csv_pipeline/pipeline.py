from __future__ import annotations

import csv
import hashlib
import io
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, BinaryIO, cast
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session

from stock_import.csv_pipeline.errors import CsvIssue, ErrorCollector
from stock_import.csv_pipeline.normalize import REQUIRED_COLUMNS, normalize_cell, normalize_header
from stock_import.domain.exceptions import PayloadTooLargeError, ValidationFailedError
from stock_import.settings import Settings

COPY_SQL = """
COPY report_rows (
    report_id,
    line_number,
    warehouse_code,
    warehouse_name,
    sku,
    product_name,
    quantity_raw,
    raw_record
) FROM STDIN
"""


@dataclass(slots=True)
class LoadResult:
    rows_count: int
    checksum_sha256: str
    errors: ErrorCollector


class HashingReader(io.RawIOBase):
    """Обёртка над бинарным потоком: считает SHA-256 и ограничивает размер."""

    def __init__(
        self,
        raw: BinaryIO,
        max_bytes: int,
        *,
        on_progress: Any | None = None,
        heartbeat_every: int = 32 * 1024 * 1024,
    ) -> None:
        super().__init__()
        self._raw = raw
        self._max_bytes = max_bytes
        self._on_progress = on_progress
        self._heartbeat_every = max(heartbeat_every, 1)
        self._last_heartbeat = 0
        self.total = 0
        self.hasher = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            size = 64 * 1024
        chunk = self._raw.read(size)
        if not chunk:
            return b""
        self.total += len(chunk)
        if self.total > self._max_bytes:
            raise PayloadTooLargeError(
                f"объект превышает максимальный размер {self._max_bytes} байт"
            )
        self.hasher.update(chunk)
        if self._on_progress and self.total - self._last_heartbeat >= self._heartbeat_every:
            self._on_progress()
            self._last_heartbeat = self.total
        return chunk

    def drain(self) -> None:
        while self.read(1024 * 1024):
            pass

    def readinto(self, b) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def _finish_hash(hashing: HashingReader) -> str:
    try:
        hashing.drain()
    except PayloadTooLargeError:
        raise
    except Exception:
        pass
    return hashing.hasher.hexdigest()


def _safe_raw(row: list[str], limit: int) -> str:
    joined = ",".join(row)
    if len(joined) > limit:
        return joined[:limit] + "…"
    return joined


def _header_map(header: list[str], errors: ErrorCollector) -> dict[str, int] | None:
    normalized = [normalize_header(item) for item in header]
    if any("\x00" in item for item in normalized):
        errors.add("NUL-байт в заголовке CSV", row_number=1, field="header")
        return None
    mapping: dict[str, int] = {}
    for index, name in enumerate(normalized):
        if name in REQUIRED_COLUMNS and name not in mapping:
            mapping[name] = index
    missing = [name for name in REQUIRED_COLUMNS if name not in mapping]
    if missing:
        errors.add(
            f"отсутствуют обязательные колонки: {', '.join(missing)}",
            row_number=1,
            field="header",
            raw_data=",".join(normalized),
        )
        return None
    return mapping


def stream_csv_to_staging(
    session: Session,
    report_id: UUID,
    binary_stream: BinaryIO,
    settings: Settings,
    *,
    on_progress: Any | None = None,
) -> LoadResult:
    errors = ErrorCollector(settings.max_stored_errors)
    hashing = HashingReader(
        binary_stream,
        settings.max_upload_bytes,
        on_progress=on_progress,
        heartbeat_every=settings.lease_heartbeat_bytes,
    )
    text_stream = io.TextIOWrapper(
        io.BufferedReader(hashing, buffer_size=1024 * 1024),
        encoding="utf-8-sig",
        newline="",
        errors="strict",
    )
    csv.field_size_limit(settings.max_csv_record_bytes)
    reader = csv.reader(text_stream, delimiter=",", quotechar='"', doublequote=True)
    rows_count = 0

    sa_conn = session.connection()

    try:
        header = next(reader)
    except StopIteration:
        errors.add("CSV-файл пустой")
        return LoadResult(0, _finish_hash(hashing), errors)
    except UnicodeDecodeError:
        errors.add("файл не является корректным UTF-8")
        return LoadResult(0, _finish_hash(hashing), errors)
    except csv.Error as exc:
        errors.add(f"ошибка разбора CSV в заголовке: {exc}", row_number=1, field="header")
        return LoadResult(0, _finish_hash(hashing), errors)

    mapping = _header_map(header, errors)
    if mapping is None:
        return LoadResult(0, _finish_hash(hashing), errors)

    def iter_rows() -> Iterator[tuple]:
        nonlocal rows_count
        for line_number, row in enumerate(reader, start=2):
            raw = _safe_raw(row, settings.max_csv_record_bytes)
            if any("\x00" in field for field in row):
                errors.add("NUL-байт в записи CSV", row_number=line_number, raw_data=raw)
                continue
            record_len = sum(len(field.encode("utf-8")) for field in row) + max(len(row) - 1, 0)
            if record_len > settings.max_csv_record_bytes:
                errors.add(
                    f"запись CSV превышает {settings.max_csv_record_bytes} байт",
                    row_number=line_number,
                    raw_data=raw,
                )
                continue
            max_index = max(mapping.values())
            if len(row) <= max_index:
                errors.add(
                    "в записи CSV меньше колонок, чем требует заголовок",
                    row_number=line_number,
                    raw_data=raw,
                )
                continue
            cells = {name: normalize_cell(row[index]) for name, index in mapping.items()}
            for name, value in cells.items():
                limit = (
                    settings.max_code_length
                    if name in {"warehouse_code", "sku"}
                    else settings.max_field_length
                )
                if len(value) > limit:
                    errors.add(
                        f"{name} превышает максимальную длину {limit}",
                        row_number=line_number,
                        field=name,
                        raw_data=raw,
                    )
            rows_count += 1
            yield (
                str(report_id),
                line_number,
                cells["warehouse_code"],
                cells["warehouse_name"],
                cells["sku"],
                cells["product_name"],
                cells["quantity"],
                raw,
            )

    try:
        raw_conn = cast(Any, sa_conn.connection)
        with raw_conn.cursor() as cursor:
            with cursor.copy(COPY_SQL) as copy:
                for tuple_row in iter_rows():
                    copy.write_row(tuple_row)
    except UnicodeDecodeError:
        errors.add("файл не является корректным UTF-8")
    except csv.Error as exc:
        errors.add(f"ошибка разбора CSV: {exc}")
    except PayloadTooLargeError:
        raise

    return LoadResult(rows_count, _finish_hash(hashing), errors)


def collect_sql_validation_errors(
    session: Session,
    report_id: UUID,
    settings: Settings,
) -> list[CsvIssue]:
    remaining = max(settings.max_stored_errors, 1)
    params = {"rid": report_id, "lim": remaining}
    issues: list[CsvIssue] = []

    queries = [
        (
            "warehouse_code",
            "warehouse_code пустое",
            """
            SELECT line_number, 'warehouse_code', 'warehouse_code пустое', raw_record
            FROM report_rows
            WHERE report_id = :rid AND warehouse_code = ''
            ORDER BY line_number
            LIMIT :lim
            """,
        ),
        (
            "warehouse_name",
            "warehouse_name пустое",
            """
            SELECT line_number, 'warehouse_name', 'warehouse_name пустое', raw_record
            FROM report_rows
            WHERE report_id = :rid AND warehouse_name = ''
            ORDER BY line_number
            LIMIT :lim
            """,
        ),
        (
            "sku",
            "sku пустое",
            """
            SELECT line_number, 'sku', 'sku пустое', raw_record
            FROM report_rows
            WHERE report_id = :rid AND sku = ''
            ORDER BY line_number
            LIMIT :lim
            """,
        ),
        (
            "product_name",
            "product_name пустое",
            """
            SELECT line_number, 'product_name', 'product_name пустое', raw_record
            FROM report_rows
            WHERE report_id = :rid AND product_name = ''
            ORDER BY line_number
            LIMIT :lim
            """,
        ),
        (
            "quantity",
            "quantity должно быть целым числом >= 0",
            """
            SELECT line_number, 'quantity',
                   CASE
                     WHEN quantity_raw = '' THEN 'quantity пустое'
                     WHEN quantity_raw ~ '^-?[0-9]+\\.[0-9]+$'
                       THEN 'quantity должно быть целым числом >= 0'
                     WHEN quantity_raw ~ '^-?[0-9]+$' AND quantity_raw::numeric < 0
                       THEN 'quantity должно быть целым числом >= 0'
                     WHEN quantity_raw ~ '^[0-9]+$' AND quantity_raw::numeric > 9223372036854775807
                       THEN 'quantity превышает диапазон BIGINT'
                     ELSE 'quantity должно быть целым числом >= 0'
                   END,
                   raw_record
            FROM report_rows
            WHERE report_id = :rid
              AND NOT (quantity_raw ~ '^[0-9]+$' AND quantity_raw::numeric <= 9223372036854775807)
            ORDER BY line_number
            LIMIT :lim
            """,
        ),
        (
            "warehouse_code+sku",
            "дубликат пары warehouse_code + sku",
            """
            SELECT MIN(line_number), 'warehouse_code+sku',
                   'дубликат пары warehouse_code + sku',
                   MIN(raw_record)
            FROM report_rows
            WHERE report_id = :rid
            GROUP BY warehouse_code, sku
            HAVING COUNT(*) > 1
            ORDER BY 1
            LIMIT :lim
            """,
        ),
        (
            "warehouse_name",
            "у одного warehouse_code разные warehouse_name",
            """
            SELECT MIN(line_number), 'warehouse_name',
                   'у одного warehouse_code разные warehouse_name',
                   MIN(raw_record)
            FROM report_rows
            WHERE report_id = :rid
            GROUP BY warehouse_code
            HAVING COUNT(DISTINCT warehouse_name) > 1
            ORDER BY 1
            LIMIT :lim
            """,
        ),
        (
            "product_name",
            "у одного sku разные product_name",
            """
            SELECT MIN(line_number), 'product_name',
                   'у одного sku разные product_name',
                   MIN(raw_record)
            FROM report_rows
            WHERE report_id = :rid
            GROUP BY sku
            HAVING COUNT(DISTINCT product_name) > 1
            ORDER BY 1
            LIMIT :lim
            """,
        ),
    ]

    for _field, _message, sql in queries:
        if remaining <= 0:
            break
        params = {"rid": report_id, "lim": remaining}
        rows = session.execute(text(sql), params).all()
        for row_number, field, message, raw_record in rows:
            issues.append(
                CsvIssue(
                    row_number=row_number,
                    field=field,
                    message=message,
                    raw_data=raw_record,
                )
            )
        remaining = settings.max_stored_errors - len(issues)
    return issues


def count_sql_validation_errors(session: Session, report_id: UUID) -> int:
    row = session.execute(
        text(
            """
            SELECT
              (SELECT count(*) FROM report_rows
               WHERE report_id = :rid AND warehouse_code = '') +
              (SELECT count(*) FROM report_rows
               WHERE report_id = :rid AND warehouse_name = '') +
              (SELECT count(*) FROM report_rows
               WHERE report_id = :rid AND sku = '') +
              (SELECT count(*) FROM report_rows
               WHERE report_id = :rid AND product_name = '') +
              (SELECT count(*) FROM report_rows
               WHERE report_id = :rid
                 AND NOT (quantity_raw ~ '^[0-9]+$'
                          AND quantity_raw::numeric <= 9223372036854775807)) +
              (SELECT count(*) FROM (
                  SELECT 1 FROM report_rows
                  WHERE report_id = :rid
                  GROUP BY warehouse_code, sku
                  HAVING count(*) > 1
              ) duplicates) +
              (SELECT count(*) FROM (
                  SELECT 1 FROM report_rows
                  WHERE report_id = :rid
                  GROUP BY warehouse_code
                  HAVING count(DISTINCT warehouse_name) > 1
              ) warehouse_conflicts) +
              (SELECT count(*) FROM (
                  SELECT 1 FROM report_rows
                  WHERE report_id = :rid
                  GROUP BY sku
                  HAVING count(DISTINCT product_name) > 1
              ) product_conflicts)
            """
        ),
        {"rid": report_id},
    ).scalar_one()
    return int(row)


def apply_snapshot(session: Session, report_id: UUID, settings: Settings) -> dict:
    session.execute(
        text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": settings.apply_lock_id}
    )
    session.execute(
        text(
            """
            INSERT INTO warehouses (id, code, name, created_at, updated_at)
            SELECT gen_random_uuid(), warehouse_code, MIN(warehouse_name), now(), now()
            FROM report_rows
            WHERE report_id = :rid
            GROUP BY warehouse_code
            ON CONFLICT (code) DO UPDATE
            SET name = EXCLUDED.name, updated_at = now()
            """
        ),
        {"rid": report_id},
    )
    session.execute(
        text(
            """
            INSERT INTO products (id, sku, name, created_at, updated_at)
            SELECT gen_random_uuid(), sku, MIN(product_name), now(), now()
            FROM report_rows
            WHERE report_id = :rid
            GROUP BY sku
            ON CONFLICT (sku) DO UPDATE
            SET name = EXCLUDED.name, updated_at = now()
            """
        ),
        {"rid": report_id},
    )

    counts = session.execute(
        text(
            """
            WITH csv_pairs AS (
                SELECT w.id AS warehouse_id, p.id AS product_id, r.quantity_raw::bigint AS quantity
                FROM report_rows r
                JOIN warehouses w ON w.code = r.warehouse_code
                JOIN products p ON p.sku = r.sku
                WHERE r.report_id = :rid
            ),
            report_wh AS (
                SELECT DISTINCT warehouse_id FROM csv_pairs
            ),
            created AS (
                SELECT count(*)::int AS n
                FROM csv_pairs c
                WHERE NOT EXISTS (
                    SELECT 1 FROM stocks s
                    WHERE s.warehouse_id = c.warehouse_id AND s.product_id = c.product_id
                )
            ),
            updated AS (
                SELECT count(*)::int AS n
                FROM csv_pairs c
                WHERE EXISTS (
                    SELECT 1 FROM stocks s
                    WHERE s.warehouse_id = c.warehouse_id AND s.product_id = c.product_id
                )
            ),
            zeroed AS (
                SELECT count(*)::int AS n
                FROM stocks s
                JOIN report_wh rw ON rw.warehouse_id = s.warehouse_id
                WHERE s.quantity <> 0
                  AND NOT EXISTS (
                    SELECT 1 FROM csv_pairs c
                    WHERE c.warehouse_id = s.warehouse_id AND c.product_id = s.product_id
                )
            ),
            existing_on_warehouses AS (
                SELECT count(*)::int AS n
                FROM stocks s
                JOIN report_wh rw ON rw.warehouse_id = s.warehouse_id
            )
            SELECT created.n, updated.n, zeroed.n, existing_on_warehouses.n
            FROM created, updated, zeroed, existing_on_warehouses
            """
        ),
        {"rid": report_id},
    ).one()
    created_count, updated_count, zeroed_count, existing_on_warehouses = (
        int(counts[0]),
        int(counts[1]),
        int(counts[2]),
        int(counts[3]),
    )

    session.execute(
        text(
            """
            INSERT INTO stocks (
                id, warehouse_id, product_id, quantity, source_report_id, updated_at
            )
            SELECT gen_random_uuid(), w.id, p.id, r.quantity_raw::bigint, :rid, now()
            FROM report_rows r
            JOIN warehouses w ON w.code = r.warehouse_code
            JOIN products p ON p.sku = r.sku
            WHERE r.report_id = :rid
            ON CONFLICT (warehouse_id, product_id) DO UPDATE
            SET quantity = EXCLUDED.quantity,
                source_report_id = EXCLUDED.source_report_id,
                updated_at = now()
            """
        ),
        {"rid": report_id},
    )
    session.execute(
        text(
            """
            UPDATE stocks s
            SET quantity = 0,
                source_report_id = :rid,
                updated_at = now()
            FROM warehouses w
            WHERE s.warehouse_id = w.id
              AND s.quantity <> 0
              AND w.code IN (
                  SELECT DISTINCT warehouse_code FROM report_rows WHERE report_id = :rid
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM report_rows r
                  JOIN products p ON p.sku = r.sku
                  WHERE r.report_id = :rid
                    AND r.warehouse_code = w.code
                    AND p.id = s.product_id
              )
            """
        ),
        {"rid": report_id},
    )
    session.execute(text("DELETE FROM report_rows WHERE report_id = :rid"), {"rid": report_id})
    return {
        "created_count": created_count,
        "updated_count": updated_count,
        "zeroed_count": zeroed_count,
        "existing_on_warehouses": existing_on_warehouses,
    }


def build_snapshot_warning(
    *,
    rows_count: int,
    previous_rows: int | None,
    zeroed_count: int,
    existing_on_warehouses: int,
    settings: Settings,
) -> dict:
    reasons: list[str] = []
    row_drop_ratio = None
    if previous_rows and previous_rows > 0:
        row_drop_ratio = max(0.0, (previous_rows - rows_count) / previous_rows)
        if row_drop_ratio >= settings.snapshot_row_drop_ratio:
            reasons.append("row_drop_ratio")
    zeroed_ratio = (zeroed_count / existing_on_warehouses) if existing_on_warehouses else 0.0
    if existing_on_warehouses and zeroed_ratio >= settings.snapshot_zeroed_ratio:
        reasons.append("zeroed_ratio")
    warning = {
        "suspicious": bool(reasons),
        "reasons": reasons,
        "current_rows": rows_count,
        "previous_rows": previous_rows,
        "row_drop_ratio": row_drop_ratio,
        "zeroed_count": zeroed_count,
        "zeroed_ratio": zeroed_ratio,
        "blocked": bool(reasons) and settings.snapshot_block,
    }
    if warning["blocked"]:
        raise ValidationFailedError("снимок выглядит подозрительно неполным")
    return warning
