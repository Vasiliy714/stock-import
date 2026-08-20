from __future__ import annotations

import hashlib
from collections.abc import Iterator

import boto3
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError

from stock_import.domain.exceptions import NotFoundError, StorageError
from stock_import.settings import Settings


def _client(endpoint: str, settings: Settings):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name=settings.minio_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


class ObjectStorage:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.bucket = settings.minio_bucket
        self.internal = _client(settings.minio_endpoint, settings)
        self.public = _client(settings.minio_public_endpoint, settings)

    def ensure_ready(self) -> None:
        try:
            self.internal.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.internal.create_bucket(Bucket=self.bucket)
        try:
            self.internal.put_bucket_cors(
                Bucket=self.bucket,
                CORSConfiguration={
                    "CORSRules": [
                        {
                            "AllowedOrigins": ["*"],
                            "AllowedMethods": ["GET", "PUT", "POST", "HEAD", "DELETE"],
                            "AllowedHeaders": ["*"],
                            "ExposeHeaders": [
                                "ETag",
                                "etag",
                                "x-amz-request-id",
                                "x-amz-version-id",
                            ],
                            "MaxAgeSeconds": 3000,
                        }
                    ]
                },
            )
        except ClientError:
            pass

    def _storage_code(self, exc: Exception) -> str | None:
        if isinstance(exc, ClientError):
            return str(exc.response.get("Error", {}).get("Code", "") or "") or None
        return None

    def _wrap(self, exc: Exception) -> StorageError:
        return StorageError(
            f"ошибка объектного хранилища: {exc.__class__.__name__}",
            storage_code=self._storage_code(exc),
        )

    def create_multipart(self, key: str, content_type: str = "text/csv") -> str:
        try:
            response = self.internal.create_multipart_upload(
                Bucket=self.bucket,
                Key=key,
                ContentType=content_type,
            )
            return response["UploadId"]
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def presign_upload_part(self, key: str, upload_id: str, part_number: int) -> str:
        try:
            return self.public.generate_presigned_url(
                "upload_part",
                Params={
                    "Bucket": self.bucket,
                    "Key": key,
                    "UploadId": upload_id,
                    "PartNumber": part_number,
                },
                ExpiresIn=self.settings.presigned_ttl_seconds,
                HttpMethod="PUT",
            )
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def list_parts(self, key: str, upload_id: str) -> list[dict]:
        parts: list[dict] = []
        token = None
        try:
            while True:
                kwargs: dict = {
                    "Bucket": self.bucket,
                    "Key": key,
                    "UploadId": upload_id,
                }
                if token is not None:
                    kwargs["PartNumberMarker"] = token
                response = self.internal.list_parts(**kwargs)
                for item in response.get("Parts") or []:
                    parts.append(
                        {
                            "PartNumber": int(item["PartNumber"]),
                            "ETag": item["ETag"],
                            "Size": int(item.get("Size") or 0),
                        }
                    )
                if not response.get("IsTruncated"):
                    break
                token = response.get("NextPartNumberMarker")
            return parts
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def complete_multipart(self, key: str, upload_id: str, parts: list[dict]) -> None:
        try:
            self.internal.complete_multipart_upload(
                Bucket=self.bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def abort_multipart(self, key: str, upload_id: str) -> None:
        try:
            self.internal.abort_multipart_upload(
                Bucket=self.bucket,
                Key=key,
                UploadId=upload_id,
            )
        except ClientError as exc:
            code = self._storage_code(exc)
            if code in {"NoSuchUpload", "NoSuchKey"}:
                return
            raise self._wrap(exc) from exc
        except BotoCoreError as exc:
            raise self._wrap(exc) from exc

    def upload_fileobj(self, key: str, fileobj: object, content_type: str = "text/csv") -> None:
        try:
            self.internal.upload_fileobj(
                fileobj,
                self.bucket,
                key,
                ExtraArgs={"ContentType": content_type},
            )
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def copy_object(
        self,
        source_key: str,
        dest_key: str,
        *,
        source_version: str | None = None,
    ) -> tuple[int, str | None]:
        try:
            copy_source: dict = {"Bucket": self.bucket, "Key": source_key}
            if source_version:
                copy_source["VersionId"] = source_version
            self.internal.copy_object(
                Bucket=self.bucket,
                Key=dest_key,
                CopySource=copy_source,
                MetadataDirective="COPY",
            )
            return self.head_object(dest_key)
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def head_object(self, key: str, version_id: str | None = None) -> tuple[int, str | None]:
        try:
            params: dict = {"Bucket": self.bucket, "Key": key}
            if version_id:
                params["VersionId"] = version_id
            head = self.internal.head_object(**params)
        except ClientError as exc:
            code = self._storage_code(exc)
            if code in {"404", "NoSuchKey", "NotFound"}:
                raise NotFoundError(f"объект не найден: {key}") from exc
            raise self._wrap(exc) from exc
        except BotoCoreError as exc:
            raise self._wrap(exc) from exc
        return int(head["ContentLength"]), head.get("VersionId")

    def delete_object(self, key: str) -> None:
        try:
            self.internal.delete_object(Bucket=self.bucket, Key=key)
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def presign_get(self, key: str, filename: str, version_id: str | None = None) -> str:
        try:
            params: dict = {
                "Bucket": self.bucket,
                "Key": key,
                "ResponseContentDisposition": f'attachment; filename="{filename}"',
                "ResponseContentType": "text/csv",
            }
            if version_id:
                params["VersionId"] = version_id
            return self.public.generate_presigned_url(
                "get_object",
                Params=params,
                ExpiresIn=self.settings.presigned_ttl_seconds,
            )
        except (ClientError, BotoCoreError) as exc:
            raise self._wrap(exc) from exc

    def open_stream(self, key: str, version_id: str | None = None):
        try:
            params: dict = {"Bucket": self.bucket, "Key": key}
            if version_id:
                params["VersionId"] = version_id
            response = self.internal.get_object(**params)
            return response["Body"]
        except ClientError as exc:
            code = self._storage_code(exc)
            if code in {"NoSuchKey", "404", "NotFound"}:
                raise NotFoundError(f"объект не найден: {key}") from exc
            raise self._wrap(exc) from exc
        except BotoCoreError as exc:
            raise self._wrap(exc) from exc

    def iter_object(
        self, key: str, chunk_size: int = 1024 * 1024, version_id: str | None = None
    ) -> Iterator[bytes]:
        body = self.open_stream(key, version_id=version_id)
        try:
            while True:
                chunk = body.read(chunk_size)
                if not chunk:
                    break
                yield chunk
        finally:
            close = getattr(body, "close", None)
            if close is not None:
                close()

    def checksum_sha256(self, key: str, version_id: str | None = None) -> str:
        digest = hashlib.sha256()
        for chunk in self.iter_object(key, version_id=version_id):
            digest.update(chunk)
        return digest.hexdigest()
