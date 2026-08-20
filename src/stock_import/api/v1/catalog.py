from uuid import UUID

from fastapi import APIRouter, Depends, Query

from stock_import.api.deps import get_catalog_service, pagination
from stock_import.api.schemas import (
    DownloadResponse,
    Page,
    ProductResponse,
    ReportErrorResponse,
    ReportResponse,
    StockResponse,
    WarehouseResponse,
)
from stock_import.application.catalogs import CatalogService
from stock_import.settings import get_settings

router = APIRouter(tags=["справочники"])


@router.get("/reports", response_model=Page[ReportResponse], summary="Список отчётов")
def list_reports(
    page: tuple[int, int] = Depends(pagination),
    service: CatalogService = Depends(get_catalog_service),
) -> Page[ReportResponse]:
    offset, limit = page
    items, total = service.list_reports(offset, limit)
    return Page(
        items=[ReportResponse.model_validate(item) for item in items],
        offset=offset,
        limit=limit,
        total=total,
    )


@router.get("/reports/{report_id}", response_model=ReportResponse, summary="Получить отчёт")
def get_report(
    report_id: UUID,
    service: CatalogService = Depends(get_catalog_service),
) -> ReportResponse:
    return ReportResponse.model_validate(service.get_report(report_id))


@router.get(
    "/reports/{report_id}/errors",
    response_model=Page[ReportErrorResponse],
    summary="Ошибки валидации отчёта",
)
def list_report_errors(
    report_id: UUID,
    page: tuple[int, int] = Depends(pagination),
    service: CatalogService = Depends(get_catalog_service),
) -> Page[ReportErrorResponse]:
    offset, limit = page
    items, total = service.list_errors(report_id, offset, limit)
    return Page(
        items=[ReportErrorResponse.model_validate(item) for item in items],
        offset=offset,
        limit=limit,
        total=total,
    )


@router.get(
    "/reports/{report_id}/download",
    response_model=DownloadResponse,
    summary="Скачать исходный CSV",
)
def download_report(
    report_id: UUID,
    service: CatalogService = Depends(get_catalog_service),
) -> DownloadResponse:
    url = service.download_url(report_id)
    return DownloadResponse(
        report_id=report_id,
        url=url,
        expires_in_seconds=get_settings().presigned_ttl_seconds,
    )


@router.get("/warehouses", response_model=Page[WarehouseResponse], summary="Список складов")
def list_warehouses(
    page: tuple[int, int] = Depends(pagination),
    service: CatalogService = Depends(get_catalog_service),
) -> Page[WarehouseResponse]:
    offset, limit = page
    items, total = service.list_warehouses(offset, limit)
    return Page(
        items=[WarehouseResponse.model_validate(item) for item in items],
        offset=offset,
        limit=limit,
        total=total,
    )


@router.get("/products", response_model=Page[ProductResponse], summary="Список товаров")
def list_products(
    page: tuple[int, int] = Depends(pagination),
    service: CatalogService = Depends(get_catalog_service),
) -> Page[ProductResponse]:
    offset, limit = page
    items, total = service.list_products(offset, limit)
    return Page(
        items=[ProductResponse.model_validate(item) for item in items],
        offset=offset,
        limit=limit,
        total=total,
    )


@router.get("/stocks", response_model=Page[StockResponse], summary="Список остатков")
def list_stocks(
    warehouse_code: str | None = Query(default=None, description="Код склада"),
    sku: str | None = Query(default=None, description="Артикул товара"),
    page: tuple[int, int] = Depends(pagination),
    service: CatalogService = Depends(get_catalog_service),
) -> Page[StockResponse]:
    offset, limit = page
    items, total = service.list_stocks(offset, limit, warehouse_code, sku)
    return Page(
        items=[
            StockResponse(
                id=item.id,
                warehouse_id=item.warehouse_id,
                warehouse_code=item.warehouse.code,
                warehouse_name=item.warehouse.name,
                product_id=item.product_id,
                sku=item.product.sku,
                product_name=item.product.name,
                quantity=item.quantity,
                source_report_id=item.source_report_id,
                updated_at=item.updated_at,
            )
            for item in items
        ],
        offset=offset,
        limit=limit,
        total=total,
    )
