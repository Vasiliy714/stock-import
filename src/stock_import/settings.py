from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "stock-import"
    app_env: str = "local"
    log_level: str = "INFO"
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    database_url: str = "postgresql+psycopg://stock:stock@postgres:5432/stock_import"

    rabbitmq_url: str = "amqp://stock:stock@rabbitmq:5672//"
    celery_queue: str = "reports"

    minio_endpoint: str = "http://minio:9000"
    minio_public_endpoint: str = "http://localhost:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"
    minio_bucket: str = "stock-reports"
    minio_region: str = "us-east-1"

    max_upload_bytes: int = 1 * 1024 * 1024 * 1024
    part_size_bytes: int = 16 * 1024 * 1024
    presigned_ttl_seconds: int = 900
    upload_session_ttl_seconds: int = 3600
    max_active_upload_sessions: int = 20

    max_stored_errors: int = 100
    max_field_length: int = 255
    max_code_length: int = 64
    max_csv_record_bytes: int = 8192

    processing_lease_seconds: int = 600
    lease_heartbeat_bytes: int = 32 * 1024 * 1024
    apply_lock_id: int = 872364
    finalize_lock_id: int = 872365
    outbox_batch_size: int = 50
    stale_pending_seconds: int = 300
    max_processing_attempts: int = 8
    finalizing_grace_seconds: int = 900

    snapshot_row_drop_ratio: float = 0.5
    snapshot_zeroed_ratio: float = 0.8
    snapshot_block: bool = False

    required_csv_columns: tuple[str, ...] = Field(
        default=("warehouse_code", "warehouse_name", "sku", "product_name", "quantity")
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
