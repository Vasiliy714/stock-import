from __future__ import annotations

import uuid

from sqlalchemy import Select, func, select
from sqlalchemy.orm import Session, selectinload

from stock_import.domain.exceptions import NotFoundError
from stock_import.infrastructure.db.models import Product, Report, ReportError, Stock, Warehouse
from stock_import.infrastructure.storage.s3 import ObjectStorage
from stock_import.settings import Settings


class CatalogService:
    def __init__(self, session: Session, storage: ObjectStorage, settings: Settings) -> None:
        self.session = session
        self.storage = storage
        self.settings = settings

    def list_reports(self, offset: int, limit: int) -> tuple[list[Report], int]:
        stmt = select(Report).order_by(Report.created_at.desc())
        return self._page(stmt, offset, limit)

    def get_report(self, report_id: uuid.UUID) -> Report:
        report = self.session.get(Report, report_id)
        if report is None:
            raise NotFoundError("отчёт не найден")
        return report

    def list_errors(
        self, report_id: uuid.UUID, offset: int, limit: int
    ) -> tuple[list[ReportError], int]:
        self.get_report(report_id)
        stmt = (
            select(ReportError)
            .where(ReportError.report_id == report_id)
            .order_by(ReportError.row_number.nulls_last(), ReportError.created_at)
        )
        return self._page(stmt, offset, limit)

    def download_url(self, report_id: uuid.UUID) -> str:
        report = self.get_report(report_id)
        return self.storage.presign_get(
            report.object_key,
            report.original_filename,
            version_id=report.object_version,
        )

    def list_warehouses(self, offset: int, limit: int) -> tuple[list[Warehouse], int]:
        stmt = select(Warehouse).order_by(Warehouse.code)
        return self._page(stmt, offset, limit)

    def list_products(self, offset: int, limit: int) -> tuple[list[Product], int]:
        stmt = select(Product).order_by(Product.sku)
        return self._page(stmt, offset, limit)

    def list_stocks(
        self,
        offset: int,
        limit: int,
        warehouse_code: str | None = None,
        sku: str | None = None,
    ) -> tuple[list[Stock], int]:
        stmt = (
            select(Stock)
            .options(selectinload(Stock.warehouse), selectinload(Stock.product))
            .join(Warehouse)
            .join(Product)
        )
        if warehouse_code:
            stmt = stmt.where(Warehouse.code == warehouse_code)
        if sku:
            stmt = stmt.where(Product.sku == sku)
        stmt = stmt.order_by(Warehouse.code, Product.sku)
        return self._page(stmt, offset, limit)

    def _page(self, stmt: Select, offset: int, limit: int) -> tuple[list, int]:
        total = self.session.scalar(select(func.count()).select_from(stmt.subquery())) or 0
        items = self.session.scalars(stmt.offset(offset).limit(limit)).all()
        return list(items), int(total)
