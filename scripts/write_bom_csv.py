#!/usr/bin/env python3
"""Записать examples/bom.csv с UTF-8 BOM."""

from pathlib import Path

content = (
    "warehouse_code,warehouse_name,sku,product_name,quantity\n"
    "MSK-1,Склад Москва,A-001,Клавиатура,10\n"
)
Path(__file__).resolve().parents[1].joinpath("examples/bom.csv").write_bytes(
    b"\xef\xbb\xbf" + content.encode("utf-8")
)
print("записан examples/bom.csv")
