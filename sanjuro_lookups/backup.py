"""Lookups' part of a backup: its settings and each provider's budget, on or off and key (typed into its settings;
not one given in the server’s environment), and what each video and series was matched with, videos by their files and
series by title. On or off is the plugin's state, which the backup keeps. Section version 1."""

from sqlalchemy import select, tuple_

from sanjuro.plugin_api import library
from sanjuro.plugin_api.models import Series, utcnow
from . import client, config
from .models import SeriesSource, VideoSource
from .providers import PROVIDERS

CHUNK = 1000


def export(db, out):
    """Its files; the matches walked by primary key, a chunk at a time."""
    out.json("settings.json", config.export(db))
    keys = {key: row.api_key for key in PROVIDERS if (row := client.state(db, key)).api_key}
    out.json("keys.json", keys)
    videos, after = [], (0, "")
    while True:
        # A keyset over the primary key `(video_id, provider)`.
        rows = list(db.scalars(
            select(VideoSource).where(tuple_(VideoSource.video_id, VideoSource.provider) > tuple_(*after))
            .order_by(VideoSource.video_id, VideoSource.provider).limit(CHUNK)
        ))  # fmt: skip
        if not rows:
            break
        files = library.files_of_videos(db, [r.video_id for r in rows])
        videos += [
            {**library.file_entry(files[r.video_id]), "provider": r.provider, "ref": r.ref, "filled": r.filled or []}
            for r in rows
            if r.video_id in files
        ]
        after = (rows[-1].video_id, rows[-1].provider)
    series, last = [], 0
    while True:
        rows = list(db.scalars(select(SeriesSource).where(SeriesSource.series_id > last).order_by(SeriesSource.series_id).limit(CHUNK)))
        if not rows:
            break
        titles = dict(db.execute(select(Series.id, Series.title).where(Series.id.in_({r.series_id for r in rows}))).all())
        series += [{"title": titles[r.series_id], "provider": r.provider, "ref": r.ref} for r in rows if r.series_id in titles]
        last = rows[-1].series_id
    out.json("matches.json", {"videos": videos, "series": series})
    return {"record_matches": len(videos), "series_matches": len(series)}


def replace(db, section):
    """Load a backup's section into the library being restored (`db`, a write transaction). Returns its counts."""
    config.restore(db, section.json("settings.json", {}))
    for key, value in section.json("keys.json", {}).items():
        provider = PROVIDERS.get(key)
        if provider is not None and provider.needs_key and isinstance(value, str) and value.strip():
            row = client.state(db, key)
            row.api_key, row.block_reason, row.blocked_until = value.strip(), None, None
    matches = section.json("matches.json", {})
    matched = series = 0
    # Section version 1 has `works`, each with every fingerprint its record had.
    entries = [
        entry
        for entry in (matches.get("videos") or matches.get("works") or [])
        if isinstance(entry, dict) and entry.get("provider") in PROVIDERS and isinstance(entry.get("ref"), str)
    ]
    for entry, video_ids in zip(entries, library.videos_of_entries(db, entries)):
        for video_id in video_ids:
            if db.get(VideoSource, (video_id, entry["provider"])) is not None:
                continue
            filled = [f for f in entry.get("filled") or [] if isinstance(f, str)]
            db.add(VideoSource(video_id=video_id, provider=entry["provider"], ref=entry["ref"], filled=filled, fetched_at=utcnow()))
            matched += 1
    for entry in matches.get("series") or []:
        if not isinstance(entry, dict) or entry.get("provider") not in PROVIDERS or not isinstance(entry.get("title"), str):
            continue
        show = library.series_by_title(db, entry["title"])
        if show is None or db.get(SeriesSource, (show.id, entry["provider"])) is not None:
            continue
        db.add(SeriesSource(series_id=show.id, provider=entry["provider"], ref=str(entry.get("ref", "")), fetched_at=utcnow()))
        series += 1
    db.flush()
    return {"record_matches": matched, "series_matches": series}
