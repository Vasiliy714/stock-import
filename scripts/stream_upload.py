#!/usr/bin/env python3
"""Загрузить CSV через упрощённый эндпоинт и дождаться обработки.

Файл читается потоком и не загружается целиком в память.
"""

from __future__ import annotations

import http.client
import json
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

API = "http://localhost:8000"


def _connection() -> http.client.HTTPConnection:
    parsed = urlparse(API)
    host = parsed.hostname or "localhost"
    port = parsed.port or 80
    return http.client.HTTPConnection(host, port, timeout=600)


def request(method: str, path: str, data: bytes | None = None, headers: dict | None = None):
    conn = _connection()
    try:
        conn.request(method, path, body=data, headers=headers or {})
        response = conn.getresponse()
        body = response.read()
        if response.status >= 400:
            raise RuntimeError(f"{response.status} {body.decode('utf-8', errors='replace')}")
        if not body:
            return {}
        return json.loads(body)
    finally:
        conn.close()


def put_file(upload_id: str, path: Path) -> dict:
    filename = path.name
    file_size = path.stat().st_size
    boundary = "----StockImportBoundary"
    preamble = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        "Content-Type: text/csv\r\n\r\n"
    ).encode()
    epilogue = f"\r\n--{boundary}--\r\n".encode()
    content_length = len(preamble) + file_size + len(epilogue)
    conn = _connection()
    try:
        conn.putrequest("PUT", f"/api/v1/uploads/{upload_id}/content")
        conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
        conn.putheader("Content-Length", str(content_length))
        conn.endheaders()
        conn.send(preamble)
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                conn.send(chunk)
        conn.send(epilogue)
        response = conn.getresponse()
        body = response.read()
        if response.status >= 400:
            raise RuntimeError(f"{response.status} {body.decode('utf-8', errors='replace')}")
        return json.loads(body) if body else {}
    finally:
        conn.close()


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "examples/success.csv")
    session = request(
        "POST",
        "/api/v1/uploads",
        json.dumps(
            {
                "filename": path.name,
                "size_bytes": path.stat().st_size,
                "content_type": "text/csv",
            }
        ).encode(),
        {"Content-Type": "application/json"},
    )
    upload_id = session["upload_id"]
    completed = put_file(upload_id, path)
    report_id = completed["report_id"]
    print(f"upload_id={upload_id}")
    print(f"report_id={report_id}")
    for _ in range(30):
        report = request("GET", f"/api/v1/reports/{report_id}")
        print(f"status={report['status']}")
        if report["status"] in {"completed", "failed"}:
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return 0 if report["status"] == "completed" else 1
        time.sleep(1)
    print("истекло время ожидания")
    return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from exc
