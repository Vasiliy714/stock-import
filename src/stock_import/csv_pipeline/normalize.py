from __future__ import annotations

REQUIRED_COLUMNS = ("warehouse_code", "warehouse_name", "sku", "product_name", "quantity")
QUANTITY_PATTERN = r"^[0-9]+$"
BIGINT_MAX = 9_223_372_036_854_775_807


def normalize_cell(value: str) -> str:
    """Обрезает пробелы по краям. Регистр не меняется."""
    return value.strip()


def normalize_header(value: str) -> str:
    return value.strip()


def is_valid_quantity(value: str) -> bool:
    return bool(value) and value.isdigit() and int(value) <= BIGINT_MAX
