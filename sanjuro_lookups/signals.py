"""What queues lookups besides the walk: new videos from a scan. Reads the videos by primary key `IN (...)` and
their `work_sources` by `video_id IN (...)`; one settings read, and one of the providers."""

from sqlalchemy import delete, select

from sanjuro.plugin_api.models import Video

from .models import VideoSource
from . import config as lookup_config, queue, worker


def on_new_videos(db, video_ids):
    """Queue new videos (movies and episodes without a match), in the scan's transaction."""
    cfg = lookup_config.load(db) if video_ids else None
    if cfg is None or not cfg.enabled:
        return 0
    videos = list(db.scalars(select(Video).where(Video.id.in_(list(video_ids)))))
    unanswerable = worker.unanswerable(db, cfg)
    kinds = {v.id: v.kind for v in videos if cfg.looks_up(v.kind) and v.kind not in unanswerable}
    video_ids = list(kinds)
    if not video_ids:
        return 0
    matched = set(db.scalars(select(VideoSource.video_id).where(VideoSource.video_id.in_(video_ids))))
    added = queue.enqueue(
        db, [("video", w, "other" if kinds[w] == "video" else "new") for w in video_ids if w not in matched]
    )
    if added:
        worker.wake()
    return added


def on_copied(db, video_id, source_id):
    """A video was given a copy of another's metadata: what the other was matched with is the copy's too. Two
    `work_sources` primary-key ranges."""
    db.execute(delete(VideoSource).where(VideoSource.video_id == video_id))
    for row in db.scalars(select(VideoSource).where(VideoSource.video_id == source_id)).all():
        db.add(VideoSource(
            video_id=video_id, provider=row.provider, ref=row.ref, filled=list(row.filled or []), fetched_at=row.fetched_at
        ))  # fmt: skip
    db.flush()
    queue.forget(db, video_id=video_id)
