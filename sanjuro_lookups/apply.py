"""Writing what a lookup found: by itself only into empty fields, and anything else only when someone ticks it.

Writes go through the core (`plugin_api.library.change_video`) like any edit (copies and counters stay right), with
the provider as the source, so a genre term that's neither on the list nor mapped waits in Library → Fields →
Genres, and other plugins (the caption queue) follow a changed spoken language. `work_sources.filled` lists the fields a
lookup wrote; a person's edit takes a field out of it (`forget_filled`).
"""

import re
from dataclasses import dataclass

from sqlalchemy import select

from sanjuro.plugin_api import library
from sanjuro.plugin_api.models import Video, utcnow
from .base import SUFFIXES
from .models import SeriesSource, VideoSource

# (key, label) in the order they're shown.
FIELDS = (
    ("title", "Title"),
    ("year", "Year"),
    ("description", "Description"),
    ("genre", "Genre"),
    ("director", "Director"),
    ("cast", "Cast"),
    ("writer", "Writer"),
    ("country", "Country"),
    ("rated", "Rated"),
    ("spoken_language", "Spoken language"),
)
# Keys that are the library's fields (`fields`): a lookup skips one an admin deleted.
VALUE_KEYS = ("genre", "director", "cast", "writer", "country", "rated")
# Fields of people **Fill new fields** mends from the record when they hold a value a lookup doesn't write (`_mixed`).
MENDED = ("director", "cast")
_JOINED = re.compile(r"&|\band\b", re.IGNORECASE)
# The fields added after lookups began (Sanjuro’s docs/plans/2026-12-15-22-02-51-lookup-new-fields.md): **Fill new fields**
# gives them to titles matched before.
NEW_KEYS = ("writer", "country", "rated")
LABELS = {**dict(FIELDS), "poster": "Poster"}
# What a series lookup can write. Its title is never changed by a lookup.
SERIES_FIELDS = (
    ("description", "Description"),
    ("spoken_language", "Spoken language"),
)
# Kinds that keep a provider's poster. An episode's image is a wide still, not a poster; its series has one.
POSTER_KINDS = ("movie", "video")
# A title that's only a file's numbering ("S01E02", "Episode 3", "02"): an episode's real title may replace it.
_NUMBERED = re.compile(r"^\s*(s\d+\s*e\d+|episode\s*\d+|ep\.?\s*\d+|\d+)\s*$", re.IGNORECASE)


@dataclass
class Proposal:
    key: str
    label: str
    current: object
    fetched: object
    # Ticked to start with (and filled by the queue): the field is empty here, or an episode's title is a number.
    fill: bool
    same: bool


def current_of(db, video):
    values = library.values_of(db, [video.id])[video.id]
    return {
        "title": video.title,
        "year": video.year,
        "description": video.description or "",
        **{key: values.get(key, []) for key in VALUE_KEYS},
        "spoken_language": video.spoken_language,
    }


def fields_of(db):
    """`{key: Field}` for the library's fields (a small table, read whole)."""
    return {f.key: f for f in library.fields(db)}


def _empty(value):
    return value in (None, "", [])


def fetched_of(db, record, config, fields=None):
    """What a record would write, field by field (genres as the list has them; unmapped terms are noted apart). A
    field an admin deleted has nothing to write; one that holds a single value gets the first."""
    fields = fields if fields is not None else fields_of(db)
    found = library.resolve_genres(db, record.genres) if record.genres else None
    fetched = {
        "title": record.title or None,
        "year": record.year,
        "description": record.description or None,
        "genre": found.names if found and found.names else None,
        "director": record.director or None,
        "cast": (record.cast or None) if config.fill.get("cast") else None,
        "writer": (record.writer or None) if config.fill.get("writer") else None,
        "country": (record.country or None) if config.fill.get("country") else None,
        "rated": ([record.rated] if record.rated else None) if config.fill.get("rated") else None,
        "spoken_language": record.language if config.fill.get("language") else None,
    }
    for key in VALUE_KEYS:
        field = fields.get(key)
        if field is None:
            fetched[key] = None
        elif fetched[key] and not field.multi:
            fetched[key] = fetched[key][:1]
    unmapped = [term for _key, term in found.unmapped] if found and "genre" in fields else []
    return fetched, unmapped


def proposals(db, video, record, config):
    """Each field the record has, beside what the video has now."""
    current = current_of(db, video)
    fetched, unmapped = fetched_of(db, record, config)
    shown = []
    for key, label in FIELDS:
        if fetched[key] is None and not (key == "genre" and unmapped):
            continue
        if key == "spoken_language" and video.kind == "episode":
            continue  # a series' episodes take its language (`apply_series`)
        have, new = current[key], fetched[key]
        alike = same(have, new)
        fill = not alike and (_empty(have) or (key == "title" and video.kind == "episode" and bool(_NUMBERED.match(have or ""))))
        if key == "title" and video.kind != "episode":
            fill = False  # a title is offered, never filled by itself
        shown.append(Proposal(key, label, have, new, fill, alike))
    return shown, unmapped


def same(a, b):
    if isinstance(a, list) or isinstance(b, list):
        return sorted(x.casefold() for x in a or []) == sorted(x.casefold() for x in b or [])
    if isinstance(a, str) and isinstance(b, str):
        return a.strip() == b.strip()
    return a == b


def apply(db, video, record, keys, config, *, source=None, poster=None, replaced=None):
    """Write these fields of a record to a video, inside the caller's write transaction. Returns the keys written.

    "poster" in `keys` writes `poster` (the image's bytes) for a movie or other video; a poster it replaces goes on
    `replaced`. Remembers the match (`work_sources`) whether or not anything was written."""
    fields = fields_of(db)
    fetched, _unmapped = fetched_of(db, record, config, fields)
    changes = {}
    written = []
    language = None
    for key in keys:
        value = fetched.get(key)
        if key == "genre" and value is None and record.genres and "genre" in fields:
            value = []  # every term waits in Unmapped; nothing to write now, but the terms are noted below
        if value is None:
            continue
        if key == "spoken_language":
            language = value
        else:
            changes[key] = value
        written.append(key)
    if "genre" in keys and record.genres and "genre" in fields:
        # The provider's own words, so unmapped ones are noted for later.
        changes["genre"] = list(record.genres)
    source = source or f"lookup:{record.provider}"
    if changes or language:
        library.change_video(db, video, changes, source=source, spoken_language=language)
    if "poster" in keys and poster and takes_poster(video) and _store_poster(db, video, poster, replaced):
        written.append("poster")
    remember(db, video.id, record.provider, record.ref, written)
    return written


def fill_empty(db, video, record, config, poster=None):
    """What the queue does: write only the fields that are empty here (and an episode's numbered title), and the
    poster (`poster` is the image's bytes, fetched beforehand) when the video has none."""
    shown, _unmapped = proposals(db, video, record, config)
    keys = [p.key for p in shown if p.fill]
    if "genre" not in keys and record.genres and _empty(current_of(db, video)["genre"]) and "genre" in fields_of(db):
        keys.append("genre")  # every term unmapped: noted, so mapping them later gives this video its genres
    if poster and config.fill.get("posters") and takes_poster(video) and poster_now(video) is None:
        keys.append("poster")
    return apply(db, video, record, keys, config, poster=poster)


def _joint(value):
    """Whether a value names two people or more: "&", "and", or a comma before anything but a suffix ("Sammy Davis,
    Jr." is one person)."""
    rest = value.split(",")[1:]
    return bool(_JOINED.search(value)) or any(part.strip().casefold() not in SUFFIXES for part in rest)


def _mixed(key, values):
    """Whether a field of people holds a value a lookup doesn't write now: a suffix alone ("Jr.", from a credit
    split at every comma), or, for Director, two people or more in one ("Ethan and Joel Coen", "Bill Hobin, Michael
    Ross", from the JSON import). Cast is left with its joint-looking values: a lookup gives only a few actors, and
    "Sammy Davis, Jr." is one."""
    return any(
        value.strip().casefold() in SUFFIXES or (key == "director" and _joint(value)) for value in values or ()
    )


def _wanted(current, fields, config):
    """What **Fill new fields** can still write: each new field (`NEW_KEYS`) that's switched on, there and empty,
    and Director or Cast when it holds a value to mend (`_mixed`) and keeps several values."""
    new = [key for key in NEW_KEYS if config.fill.get(key) and key in fields and _empty(current[key])]
    mend = [
        key for key in MENDED
        if key in fields and fields[key].multi and (key != "cast" or config.fill.get("cast")) and _mixed(key, current[key])
    ]  # fmt: skip
    return new + mend


def new_wanted(db, video, config):
    """The fields **Fill new fields** could still write to a video (`_wanted`). When there are none it needn't read
    an answer."""
    return _wanted(current_of(db, video), fields_of(db), config)


def fill_new(db, video, record, config):
    """What **Fill new fields** writes from a title's record: the fields added since it was matched (`NEW_KEYS`),
    only where they're empty, and a Director or Cast to mend (`_mixed`), replaced by the record's whole. Returns
    the keys written."""
    fields = fields_of(db)
    fetched, _unmapped = fetched_of(db, record, config, fields)
    keys = [key for key in _wanted(current_of(db, video), fields, config) if fetched.get(key)]
    return apply(db, video, record, keys, config)


def takes_poster(video):
    return video.kind in POSTER_KINDS


def poster_now(owner):
    """What poster a video or series has: "chosen" (a lookup's or a chosen frame), "folder" (a poster.jpg), or None."""
    if owner.art_poster:
        return "chosen"
    if owner.poster_path:
        return "folder"
    return None


def poster_offer(owner, record, config, image_url):
    """The comparison page's Poster row: `{"now", "image", "fetched", "fill"}`, or None when there's nothing to
    offer (no poster from the provider, or an episode). Offered whatever the lookup settings say; ticked to start with
    when it has none and lookups fill posters."""
    if not (record and record.poster):
        return None
    if isinstance(owner, Video) and not takes_poster(owner):
        return None
    now = poster_now(owner)
    fill = now is None and bool(config.fill.get("posters"))
    return {"now": now, "image": image_url if now else None, "fetched": record.poster, "fill": fill}


def _store_poster(db, owner, image, replaced):
    """Crop a provider's poster and point a video or series at it (a core write). Returns whether it was written; the
    old value goes on `replaced`, for the caller to remove once the change commits (`library.remove_art`)."""
    written, old = library.store_poster(db, owner, image)
    if old and replaced is not None:
        replaced.append(old)
    return written


def remember(db, video_id, provider, ref, written=()):
    row = db.get(VideoSource, (video_id, provider))
    if row is None:
        db.add(VideoSource(video_id=video_id, provider=provider, ref=ref, filled=sorted(set(written)), fetched_at=utcnow()))
    else:
        row.filled = sorted(set(row.filled or []) | set(written)) if row.ref == ref else sorted(set(written))
        row.ref, row.fetched_at = ref, utcnow()
    db.flush()


def forget_filled(db, video_id, keys):
    """A person changed these fields: they're theirs now. The `work_sources` range for the video."""
    keys = set(keys)
    if not keys:
        return
    for row in db.scalars(select(VideoSource).where(VideoSource.video_id == video_id)):
        if keys & set(row.filled or []):
            row.filled = sorted(set(row.filled) - keys)


def sources_of(db, video_id):
    """`{provider: VideoSource}` for one video: its primary-key range."""
    return {row.provider: row for row in db.scalars(select(VideoSource).where(VideoSource.video_id == video_id))}


def series_sources_of(db, series_id):
    return {row.provider: row for row in db.scalars(select(SeriesSource).where(SeriesSource.series_id == series_id))}


def remember_series(db, series_id, provider, ref):
    row = db.get(SeriesSource, (series_id, provider))
    if row is None:
        db.add(SeriesSource(series_id=series_id, provider=provider, ref=ref, fetched_at=utcnow()))
    else:
        row.ref, row.fetched_at = ref, utcnow()
    db.flush()


def series_proposals(series, record, config):
    """Each field a series lookup can write that the record has, beside what the series has now."""
    current = {"description": series.description or "", "spoken_language": series.spoken_language}
    fetched = {
        "description": record.description or None,
        "spoken_language": record.language if config.fill.get("language") else None,
    }
    shown = []
    for key, label in SERIES_FIELDS:
        if fetched[key] is None:
            continue
        alike = same(current[key], fetched[key])
        shown.append(Proposal(key, label, current[key], fetched[key], not alike and _empty(current[key]), alike))
    return shown


def apply_series(db, series, record, config, poster=None):
    """What the queue does for a series: fill its empty description and spoken language, and its poster when it
    has none (`poster` is the image's bytes, fetched beforehand). Returns what was written."""
    keys = [p.key for p in series_proposals(series, record, config) if p.fill]
    if config.fill.get("posters") and poster and poster_now(series) is None:
        keys.append("poster")
    return apply_series_fields(db, series, record, keys, config, poster=poster)


def apply_series_fields(db, series, record, keys, config, *, poster=None, replaced=None):
    """Write these fields of a record to a series, replacing what's there, inside the caller's write transaction.
    A poster it replaces goes on `replaced`. Remembers the match. Returns what was written."""
    written = []
    shown = {p.key: p for p in series_proposals(series, record, config)}
    if "description" in keys and "description" in shown and not shown["description"].same:
        library.change_series(db, series, description=record.description)
        written.append("description")
    if "spoken_language" in keys and "spoken_language" in shown and not shown["spoken_language"].same:
        library.change_series(db, series, spoken_language=record.language)
        written.append("spoken_language")
    if "poster" in keys and poster and _store_poster(db, series, poster, replaced):
        written.append("poster")
    remember_series(db, series.id, record.provider, record.ref)
    return written
