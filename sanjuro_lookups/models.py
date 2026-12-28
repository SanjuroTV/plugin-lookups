"""Lookups' tables. Its migrations (`migrations/`) make them; uninstalling drops them (and with them what each
record and series was matched with online)."""

from datetime import datetime

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    Text,
)
from sqlalchemy.orm import Mapped, mapped_column

from sanjuro.plugin_api.models import Base, utcnow


class LookupProvider(Base):
    """A metadata provider's settings and state: its key, today's requests, and whether it's resting."""

    __tablename__ = "lookup_providers"

    key: Mapped[str] = mapped_column(String(16), primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    api_key: Mapped[str | None] = mapped_column(Text)
    daily_budget: Mapped[int | None] = mapped_column(Integer)
    # The UTC day `used_today` counts.
    day: Mapped[str | None] = mapped_column(String(10))
    used_today: Mapped[int] = mapped_column(Integer, default=0)
    # Resting (throttled, out of requests, failing) until then; `block_reason` says why. "key" stops it outright.
    blocked_until: Mapped[datetime | None] = mapped_column(DateTime)
    block_reason: Mapped[str | None] = mapped_column(String(16))
    backoff_s: Mapped[float] = mapped_column(Float, default=0)
    last_ok_at: Mapped[datetime | None] = mapped_column(DateTime)
    last_error: Mapped[str | None] = mapped_column(Text)


class VideoSource(Base):
    """A video matched with a provider's title, and the fields a lookup filled (a person's edit takes one out)."""

    __tablename__ = "work_sources"
    __table_args__ = (
        PrimaryKeyConstraint("video_id", "provider"),
        Index("ix_work_sources_ref", "provider", "ref"),
        {"sqlite_with_rowid": False},
    )

    video_id: Mapped[int] = mapped_column(ForeignKey("videos.id", ondelete="CASCADE"))
    provider: Mapped[str] = mapped_column(String(16))
    ref: Mapped[str] = mapped_column(String(64))
    filled: Mapped[list] = mapped_column(JSON, default=list)
    fetched_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class SeriesSource(Base):
    __tablename__ = "series_sources"
    __table_args__ = (
        PrimaryKeyConstraint("series_id", "provider"),
        Index("ix_series_sources_ref", "provider", "ref"),
        {"sqlite_with_rowid": False},
    )

    series_id: Mapped[int] = mapped_column(ForeignKey("series.id", ondelete="CASCADE"))
    provider: Mapped[str] = mapped_column(String(16))
    ref: Mapped[str] = mapped_column(String(64))
    fetched_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class LookupCache(Base):
    """A provider's answer to one request, kept so applying, choosing and the next episode cost nothing."""

    __tablename__ = "lookup_cache"
    __table_args__ = (
        PrimaryKeyConstraint("provider", "key"),
        Index("ix_lookup_cache_fetched", "fetched_at"),
        {"sqlite_with_rowid": False},
    )

    provider: Mapped[str] = mapped_column(String(16))
    key: Mapped[str] = mapped_column(Text)
    body: Mapped[str] = mapped_column(Text)
    fetched_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
