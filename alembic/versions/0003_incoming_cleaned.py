from typing import Sequence

revision: str = "0003_incoming_cleaned"
down_revision: str | None = "0002_upload_locking"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    from alembic import op

    op.execute(
        """
        ALTER TABLE upload_sessions
            ADD COLUMN IF NOT EXISTS incoming_cleaned_at TIMESTAMPTZ;
        """
    )


def downgrade() -> None:
    from alembic import op

    op.execute(
        """
        ALTER TABLE upload_sessions
            DROP COLUMN IF EXISTS incoming_cleaned_at;
        """
    )
