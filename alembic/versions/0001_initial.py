from typing import Sequence

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    from alembic import op

    op.execute(
        """
        CREATE SEQUENCE report_apply_seq;

        CREATE TABLE reports (
            id UUID PRIMARY KEY,
            apply_sequence BIGINT NOT NULL UNIQUE DEFAULT nextval('report_apply_seq'),
            original_filename VARCHAR(255) NOT NULL,
            object_key VARCHAR(512) NOT NULL,
            object_version VARCHAR(128),
            size_bytes BIGINT NOT NULL,
            checksum_sha256 VARCHAR(64),
            status VARCHAR(32) NOT NULL,
            rows_count INTEGER,
            created_count INTEGER,
            updated_count INTEGER,
            zeroed_count INTEGER,
            errors_count INTEGER NOT NULL DEFAULT 0,
            errors_truncated BOOLEAN NOT NULL DEFAULT FALSE,
            technical_error TEXT,
            snapshot_warning JSONB,
            processing_started_at TIMESTAMPTZ,
            processing_lease_until TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            completed_at TIMESTAMPTZ
        );
        CREATE INDEX ix_reports_status_created ON reports (status, created_at);
        CREATE INDEX ix_reports_apply_sequence ON reports (apply_sequence);
        CREATE INDEX ix_reports_lease ON reports (status, processing_lease_until);

        CREATE TABLE upload_sessions (
            id UUID PRIMARY KEY,
            status VARCHAR(32) NOT NULL,
            original_filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(128) NOT NULL DEFAULT 'text/csv',
            declared_size_bytes BIGINT,
            actual_size_bytes BIGINT,
            part_size_bytes INTEGER NOT NULL,
            parts_count INTEGER NOT NULL,
            incoming_key VARCHAR(512) NOT NULL,
            multipart_upload_id VARCHAR(512),
            expires_at TIMESTAMPTZ NOT NULL,
            report_id UUID REFERENCES reports(id),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX ix_upload_sessions_status_created ON upload_sessions (status, created_at);
        CREATE INDEX ix_upload_sessions_expires_at ON upload_sessions (expires_at);

        CREATE TABLE report_errors (
            id UUID PRIMARY KEY,
            report_id UUID NOT NULL REFERENCES reports(id) ON DELETE CASCADE,
            row_number INTEGER,
            field VARCHAR(64),
            message TEXT NOT NULL,
            raw_data TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE INDEX ix_report_errors_report_id ON report_errors (report_id);

        CREATE TABLE warehouses (
            id UUID PRIMARY KEY,
            code VARCHAR(64) NOT NULL UNIQUE,
            name VARCHAR(255) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE products (
            id UUID PRIMARY KEY,
            sku VARCHAR(64) NOT NULL UNIQUE,
            name VARCHAR(255) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE stocks (
            id UUID PRIMARY KEY,
            warehouse_id UUID NOT NULL REFERENCES warehouses(id),
            product_id UUID NOT NULL REFERENCES products(id),
            quantity BIGINT NOT NULL,
            source_report_id UUID REFERENCES reports(id),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            CONSTRAINT uq_stocks_warehouse_product UNIQUE (warehouse_id, product_id),
            CONSTRAINT ck_stocks_quantity_non_negative CHECK (quantity >= 0)
        );
        CREATE INDEX ix_stocks_warehouse_id ON stocks (warehouse_id);
        CREATE INDEX ix_stocks_product_id ON stocks (product_id);
        CREATE INDEX ix_stocks_source_report_id ON stocks (source_report_id);

        CREATE TABLE report_rows (
            id BIGSERIAL PRIMARY KEY,
            report_id UUID NOT NULL REFERENCES reports(id) ON DELETE CASCADE,
            line_number INTEGER NOT NULL,
            warehouse_code TEXT NOT NULL,
            warehouse_name TEXT NOT NULL,
            sku TEXT NOT NULL,
            product_name TEXT NOT NULL,
            quantity_raw TEXT NOT NULL,
            raw_record TEXT
        );
        CREATE INDEX ix_report_rows_report_id ON report_rows (report_id);
        CREATE INDEX ix_report_rows_report_wh_sku ON report_rows (report_id, warehouse_code, sku);
        CREATE INDEX ix_report_rows_report_wh ON report_rows (report_id, warehouse_code);
        CREATE INDEX ix_report_rows_report_sku ON report_rows (report_id, sku);

        CREATE TABLE outbox_events (
            id BIGSERIAL PRIMARY KEY,
            event_type VARCHAR(64) NOT NULL,
            payload JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            published_at TIMESTAMPTZ,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT
        );
        CREATE INDEX ix_outbox_unpublished ON outbox_events (published_at, id);
        """
    )


def downgrade() -> None:
    from alembic import op

    op.execute(
        """
        DROP TABLE IF EXISTS outbox_events;
        DROP TABLE IF EXISTS report_rows;
        DROP TABLE IF EXISTS stocks;
        DROP TABLE IF EXISTS products;
        DROP TABLE IF EXISTS warehouses;
        DROP TABLE IF EXISTS report_errors;
        DROP TABLE IF EXISTS upload_sessions;
        DROP TABLE IF EXISTS reports;
        DROP SEQUENCE IF EXISTS report_apply_seq;
        """
    )
