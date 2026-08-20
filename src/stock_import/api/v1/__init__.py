from fastapi import APIRouter

from stock_import.api.v1 import catalog, uploads

router = APIRouter()
router.include_router(uploads.router)
router.include_router(catalog.router)
