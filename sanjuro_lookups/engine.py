"""Looking things up: finding the title a video or series is, reading it from each provider, and the queue's
`process` (one job: the core runs the queue, `plugin_api.queue`). The network part runs outside any write transaction (a provider can take seconds); what it found is written
afterwards, in one short transaction (`apply`).
"""

from dataclasses import dataclass, field, fields as dataclass_fields
from datetime import timedelta

from sqlalchemy import func, select, tuple_

from sanjuro.plugin_api.models import Series, Video, utcnow
from sanjuro.plugin_api.queue import Done, Failed as JobFailed, Hold, Later

from . import apply, config as lookup_config, ctx, fill, match, queue
from .base import Query, Record
from .client import Client, Failed, Resting

# Fields worth asking a further provider for, when the first left them empty.
WANTED = ("description", "genres", "year", "director", "cast", "language", "poster")


@dataclass
class Found:
    # matched, choose, no_match, none (nothing to look up), series (an episode waits for its series)
    outcome: str
    record: Record | None = None
    candidates: list = field(default_factory=list)
    # Every provider's record, for remembering each match.
    records: list = field(default_factory=list)
    poster: bytes | None = None
    detail: str | None = None


def merge(records):
    """One record from several, the first with a value giving each field."""
    records = [r for r in records if r is not None]
    if not records:
        return None
    merged = Record(provider=records[0].provider, ref=records[0].ref, kind=records[0].kind)
    for f in dataclass_fields(Record):
        if f.name in ("provider", "ref", "kind"):
            continue
        for record in records:
            value = getattr(record, f.name)
            if value not in (None, "", [], {}):
                setattr(merged, f.name, value)
                break
    merged.ids = {k: v for r in reversed(records) for k, v in (r.ids or {}).items() if v}
    return merged


def _missing(record):
    return any(getattr(record, name) in (None, "", []) for name in WANTED)


def search(provider, title, kind, year=None):
    """Candidates from one provider, best first."""
    candidates = provider.search(Client(provider), Query(title=title, kind=kind, year=year))
    _sure, best = match.choose(title, year, candidates)
    return best + [c for c in candidates if c not in best]


def read(cfg, kind, provider, ref):
    """A title's record from the provider it was found on, filled out by the others in `kind`'s order through
    the ids they share. A resting or failing further provider leaves its fields empty."""
    first = provider.record(Client(provider), ref, kind)
    if first is None:
        return None, []
    records = [first]
    for other in cfg.providers_for(kind):
        if other.key == provider.key or not _missing(merge(records)):
            continue
        try:
            client = Client(other)
            other_ref = other.find(client, first.ids)
            found = other.record(client, other_ref, kind) if other_ref else None
        except (Resting, Failed):
            continue
        if found is not None:
            records.append(found)
    return merge(records), records


def find_title(cfg, kind, title, year):
    """Look a movie or series up with the first provider in its order: matched, choose or no_match."""
    providers = cfg.providers_for(kind)
    if not providers:
        return Found("none", detail="No provider looks these up.")
    first = providers[0]
    candidates = first.search(Client(first), Query(title=title, kind=kind, year=year))
    sure, best = match.choose(title, year, candidates)
    if sure is None:
        return Found("choose" if best else "no_match", candidates=best)
    record, records = read(cfg, kind, first, sure.ref)
    if record is None:
        return Found("no_match")
    return Found("matched", record=record, records=records)


def poster_for(cfg, record):
    """A record's poster's bytes when lookups fill posters (Library → Lookups → Settings), else None."""
    if not cfg.fill.get("posters"):
        return None
    return fetch_poster(record)


def fetch_poster(record):
    """A record's poster's bytes, or None: for someone who ticked it, whatever the lookup settings say."""
    if not record or not record.poster:
        return None
    from .providers import get

    return Client(get(record.provider)).image(record.poster)


def _special(video, specials):
    """The one special with the video's title, listed in its season (in any, for a video in season 0), or None."""
    found = [
        record
        for record in specials
        if video.season_no in (0, record.season) and match.same_title(video.title, record.title)
    ]
    return found[0] if len(found) == 1 else None


def find_episode(cfg, video, series_refs):
    """An episode through its series' matches (`{provider: ref}`): each provider's episode list, by season and
    episode number, then its own record where the list has no description; genres come from the series.

    An episode whose number a provider doesn't have may be a special it lists without one (`_special`). Its number is
    then the library's own, so another provider's episode with that number, asked before or after, is used only when its
    title agrees."""

    records = []
    special = False
    for provider in cfg.providers_for("episode"):
        ref = series_refs.get(provider.key)
        if ref is None:
            continue
        try:
            client = Client(provider)
            entry = provider.episodes(client, ref).get((video.season_no, video.episode_no))
            if special and entry is not None and not match.same_title(video.title, entry.title):
                entry = None
            if entry is None:
                entry = _special(video, provider.specials(client, ref))
                if entry is None:
                    continue
                special = True
                records = [r for r in records if match.same_title(video.title, r.title)]
            if provider.episode_requests and not entry.description:
                entry = provider.record(client, entry.ref, "episode") or entry
            show = provider.record(client, ref, "series")  # cached: the series job read it
            if show is not None and not entry.genres:
                entry.genres = list(show.genres)
            records.append(entry)
        except (Resting, Failed):
            if not records and provider is cfg.providers_for("episode")[0]:
                raise
            continue
    record = merge(records)
    if record is None:
        return Found("no_match")
    record.kind = "episode"
    return Found("matched", record=record, records=records)


# Running a queued job


def subject_of(db, job):
    """The video or series a job is about (`Job.kind`, `Job.subject`), or None."""
    return db.get(Video if job.kind == "video" else Series, job.subject)


def look(db, job, cfg):
    """What a job finds, from the network. Raises Resting (the providers it needs rest) or Failed."""
    if job.kind == "series":
        show = db.get(Series, job.subject)
        # Its earliest episode's year: the series' range of `ix_videos_series`.
        year = db.scalar(select(func.min(Video.year)).where(Video.series_id == show.id))
        found = find_title(cfg, "series", show.title, year)
        if found.outcome == "matched":
            found.poster = poster_for(cfg, found.record)
        return found
    video = db.get(Video, job.subject)
    if not cfg.looks_up(video.kind):
        return Found("none", detail="Other videos aren’t looked up (Library → Lookups → Settings).")
    if video.kind in ("movie", lookup_config.OTHER_KIND):
        found = find_title(cfg, "movie", video.title, video.year)
        if found.outcome == "matched" and apply.poster_now(video) is None:
            found.poster = poster_for(cfg, found.record)
        return found
    if video.kind == "episode" and video.series_id is not None:
        refs = {provider: row.ref for provider, row in apply.series_sources_of(db, video.series_id).items()}
        if not refs:
            return Found("series", detail="Waits for its series to be looked up.")
        return find_episode(cfg, video, refs)
    return Found("none", detail="An episode outside a series isn’t looked up.")


# What `save` asks of its caller when a series matched: queue its episodes (`queue_episodes`).
EPISODES = "episodes"


def save(db, job, found, cfg):
    """Write what a job found, in the caller's write transaction. Returns the job's outcome: `Done`, `Hold` (a
    choice to make), or `(EPISODES, detail)` for a matched series, whose episodes are queued next."""
    subject = subject_of(db, job)
    if subject is None:
        return Done("none", "It’s no longer in the library.")
    if found.outcome == "choose":
        return Hold({"candidates": [c.to_json() for c in found.candidates]})
    if found.outcome != "matched":
        if found.outcome == "series":
            queue.enqueue(db, [("series", subject.series_id, job.reason)])
        return Done(found.outcome, found.detail)
    if job.kind == "series":
        written = apply.apply_series(db, subject, found.record, cfg, found.poster)
        for record in found.records[1:]:
            apply.remember_series(db, subject.id, record.provider, record.ref)
        return EPISODES, ", ".join(written) or None
    written = apply.fill_empty(db, subject, found.record, cfg, found.poster)
    for record in found.records[1:]:
        apply.remember(db, subject.id, record.provider, record.ref)
    return Done("matched", ", ".join(written) or None)


EPISODE_BATCH = 500


def queue_episodes(db, job, cursor):
    """Queue the next batch of a matched series' episodes, as asked for when the series was (they then run with
    automatic lookups off too, after what was asked for before): a keyset range of `ix_videos_series` from `cursor`
    (`[visible, season, episode, id]`, `[]` to start). Returns the next cursor, or None after the last."""
    query = select(Video.visible, Video.season_no, Video.episode_no, Video.id).where(Video.series_id == job.subject)
    if cursor:
        query = query.where(tuple_(Video.visible, Video.season_no, Video.episode_no, Video.id) > tuple(cursor))
    rows = db.execute(
        query.order_by(Video.visible, Video.season_no, Video.episode_no, Video.id).limit(EPISODE_BATCH)
    ).all()
    reason = "asked" if job.reason in ("moved", "asked") else "series"
    queue.enqueue(db, [("video", row.id, reason) for row in rows])
    if len(rows) < EPISODE_BATCH:
        return None
    last = rows[-1]
    return [last.visible, last.season_no, last.episode_no, last.id]


def _episodes(job, run, cursor, detail):
    """A matched series' episodes, a batch a transaction, its place kept as the job's checkpoint."""
    while cursor is not None:
        with ctx().write() as db:
            cursor = queue_episodes(db, job, cursor)
        if cursor is not None:
            run.checkpoint({"cursor": cursor, "detail": detail})
    return Done("matched", detail)


def process(ctx_, job, run):
    """Look one job up and write what it found: the queue's `process`. A **Fill new fields** job (`fill`) fills
    the new fields from the kept answer instead."""
    if job.checkpoint and "cursor" in job.checkpoint:
        return _episodes(job, run, job.checkpoint["cursor"], job.checkpoint.get("detail"))
    if job.kind == "video" and job.reason == fill.REASON:
        return fill.process(job)
    cfg = lookup_config.read()
    with ctx().read() as db:
        try:
            found = look(db, job, cfg)
        except Resting as rest:
            # The providers it needs are resting: it stays where it is.
            from .web import rest_text

            return Later(rest.until or utcnow() + timedelta(minutes=5), rest_text(rest))
        except Failed as error:
            return JobFailed(str(error))
    with ctx().write() as db:
        outcome = save(db, job, found, cfg)
    if isinstance(outcome, tuple):
        run.checkpoint({"cursor": [], "detail": outcome[1]})
        return _episodes(job, run, [], outcome[1])
    return outcome


def choose(job_id, provider_key, ref, user_id=None):
    """Someone picked a candidate for a held job (or pasted an IMDb id): read it and write it. Returns the outcome
    word; raises Resting/Failed."""
    from .providers import get

    cfg = lookup_config.read()
    handle = queue.handle()
    with ctx().read() as db:
        job = handle.job(db, job_id)
        if job is None:
            return None
        subject = subject_of(db, job)
        kind = "series" if job.kind == "series" else (subject.kind if subject else "movie")
    provider = get(provider_key)
    record, records = read(cfg, kind, provider, ref)
    found = Found("matched", record=record, records=records) if record else Found("no_match")
    if record is not None and (kind == "series" or kind in apply.POSTER_KINDS):
        found.poster = poster_for(cfg, record)
    with ctx().write() as db:
        outcome = save(db, job, found, cfg)
        if isinstance(outcome, tuple):
            # Its episodes are queued by the queue, from a checkpoint.
            handle.again(db, job_id, user_id, checkpoint={"cursor": [], "detail": outcome[1]})
            return "matched"
        handle.finish(db, job_id, outcome.outcome, outcome.detail)
    return outcome.outcome
