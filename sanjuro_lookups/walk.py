"""The backfill walk: queue every movie and episode with no match yet (and every other video, with that switch on),
when lookups are turned on, a kind of video can be looked up that couldn't before (a key was added) or an admin asks (Library → Lookups → Settings).
Approved by the maintainer (Sanjuro’s docs/plans/2026-11-30-22-06-44-metadata-lookups.md, "Table scans and approvals"): the
core walks `videos` by primary key in batches of `BATCH`, off the request path, `TURN` batches per turn of the queue
(`plugin_api.queue.Walk`, `every="asked"`; its cursor is the core's, so a walk carries on after a restart). Each
batch reads its videos by primary key `IN (...)`, their `work_sources` and jobs by `video_id IN (...)`, and their
series by primary key `IN (...)` (to queue episodes of series someone watched first).
"""

from sqlalchemy import select

from sanjuro.plugin_api.models import Series, Video
from sanjuro.plugin_api.queue import Item
from . import config as lookup_config, queue, worker
from .models import VideoSource

NAME = "videos"
BATCH = 500
TURN = 4


def rows(ctx, read, ids):
    cfg = lookup_config.load(read)
    videos = list(read.scalars(select(Video).where(Video.id.in_(ids)).order_by(Video.id)))
    matched = set(read.scalars(select(VideoSource.video_id).where(VideoSource.video_id.in_(ids))))
    queued = {k[0] for k in queue.handle().jobs_for(read, ids, kind="video")}
    series_ids = {w.series_id for w in videos if w.series_id}
    watched = set(
        read.scalars(select(Series.id).where(Series.id.in_(series_ids), Series.last_watched_at.is_not(None)))
    ) if series_ids else set()  # fmt: skip
    unanswerable = worker.unanswerable(read, cfg)
    # Other videos only with the switch on, after every movie and episode.
    return [
        Item(w.id, "other" if w.kind == "video" else ("watched" if w.series_id in watched else "library"), kind="video")
        for w in videos
        if cfg.looks_up(w.kind) and w.kind not in unanswerable and w.id not in matched and w.id not in queued
    ]


def start(db):
    """Start (or start over) the walk, in the caller's write transaction."""
    queue.handle().restart_walk(db, NAME)
