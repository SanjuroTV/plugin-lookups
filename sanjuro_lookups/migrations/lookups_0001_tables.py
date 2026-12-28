"""Lookups' tables

`lookup_providers` is a row per provider (its key, budget, on or off, and its state today); `work_sources` and
`series_sources` what each video and series was matched with, and which fields a lookup filled; `lookup_cache` the
providers' answers for a while. The queue is the core's (`queue_jobs`).

Revision ID: lookups_0001
Revises:
Create Date: 2026-12-25
"""
import sqlalchemy as sa
from alembic import op

revision = "lookups_0001"
down_revision = None
branch_labels = ("lookups",)
# No `depends_on` a core revision: a plugin's migrations run only once the core's are done.
depends_on = None


def upgrade():
    op.create_table(
        "lookup_providers",
        sa.Column("key", sa.String(16), primary_key=True),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("api_key", sa.Text(), nullable=True),
        sa.Column("daily_budget", sa.Integer(), nullable=True),
        sa.Column("day", sa.String(10), nullable=True),
        sa.Column("used_today", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("blocked_until", sa.DateTime(), nullable=True),
        sa.Column("block_reason", sa.String(16), nullable=True),
        sa.Column("backoff_s", sa.Float(), nullable=False, server_default="0"),
        sa.Column("last_ok_at", sa.DateTime(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
    )
    op.create_table(
        "work_sources",
        sa.Column("video_id", sa.Integer(), sa.ForeignKey("videos.id", ondelete="CASCADE"), nullable=False),
        sa.Column("provider", sa.String(16), nullable=False),
        sa.Column("ref", sa.String(64), nullable=False),
        sa.Column("filled", sa.JSON(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("video_id", "provider"),
        sqlite_with_rowid=False,
    )
    op.create_index("ix_work_sources_ref", "work_sources", ["provider", "ref"])
    op.create_table(
        "series_sources",
        sa.Column("series_id", sa.Integer(), sa.ForeignKey("series.id", ondelete="CASCADE"), nullable=False),
        sa.Column("provider", sa.String(16), nullable=False),
        sa.Column("ref", sa.String(64), nullable=False),
        sa.Column("fetched_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("series_id", "provider"),
        sqlite_with_rowid=False,
    )
    op.create_index("ix_series_sources_ref", "series_sources", ["provider", "ref"])
    op.create_table(
        "lookup_cache",
        sa.Column("provider", sa.String(16), nullable=False),
        sa.Column("key", sa.Text(), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("provider", "key"),
        sqlite_with_rowid=False,
    )
    op.create_index("ix_lookup_cache_fetched", "lookup_cache", ["fetched_at"])
    op.execute("INSERT INTO lookup_providers (key, enabled, used_today, backoff_s) VALUES ('omdb', 1, 0, 0), ('tvmaze', 1, 0, 0)")


def downgrade():
    op.drop_table("lookup_cache")
    op.drop_table("series_sources")
    op.drop_table("work_sources")
    op.drop_table("lookup_providers")
