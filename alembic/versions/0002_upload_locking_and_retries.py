from typing import Sequence

revision: str = "0002_upload_locking"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    from alembic import op

    op.execute(
        """
        ALTER TABLE upload_sessions
            ADD COLUMN IF NOT EXISTS final_object_key VARCHAR(512),
            ADD COLUMN IF NOT EXISTS reserved_report_id UUID;

        ALTER TABLE reports
            ADD COLUMN IF NOT EXISTS processing_attempts INTEGER NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS last_enqueued_at TIMESTAMPTZ;

        CREATE INDEX IF NOT EXISTS ix_reports_last_enqueued_at
            ON reports (status, last_enqueued_at);
        """
    )


def downgrade() -> None:
    from alembic import op

    op.execute(
        """
        DROP INDEX IF EXISTS ix_reports_last_enqueued_at;
        ALTER TABLE reports
            DROP COLUMN IF EXISTS last_enqueued_at,
            DROP COLUMN IF EXISTS processing_attempts;
        ALTER TABLE upload_sessions
            DROP COLUMN IF EXISTS reserved_report_id,
            DROP COLUMN IF EXISTS final_object_key;
        """
    )
