"""Lookups' parts of the core's pages and edits: a person's edit (the core's `changing`) makes the fields they
changed theirs, so a later lookup leaves them alone; the Look up panel on a video's edit page; and the IMDb id on
the watch page's card."""

from sanjuro.plugin_api.models import Video
from . import apply, config as lookup_config
from .models import VideoSource
from .providers import PROVIDERS


def _snapshot(db, video):
    return {**apply.current_of(db, video), "poster": video.art_poster}


def before_change(ctx, db, videos):
    """What each video's fields are before the change."""
    return {video.id: _snapshot(db, video) for video in videos}


def after_change(ctx, db, videos, before, form):
    """Fields a person changed are no longer the lookup's (`work_sources.filled`)."""
    for video_id, was in before.items():
        now = _snapshot(db, db.get(Video, video_id))
        changed = [key for key in was if not apply.same(was[key], now[key])]
        if changed:
            apply.forget_filled(db, video_id, changed)


def video_panel(ctx, db, video, **_page):
    """The Look up panel: what the video was matched with, what that filled, and Look up."""
    return {
        "sources": apply.sources_of(db, video.id),
        "labels": {key: provider.label for key, provider in PROVIDERS.items()},
        "other": lookup_config.load(db).other,
    }


def watch_data(ctx, db, video):
    """The video's IMDb id (`imdb_id`) when a lookup matched it on OMDb (`work_sources` by primary key), for linking to it."""
    omdb = db.get(VideoSource, (video.id, "omdb"))
    return {"imdb_id": omdb.ref if omdb is not None and omdb.ref.startswith("tt") else None}
