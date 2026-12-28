"""**Fill new fields**: the titles matched before Writer, Country and Rated were kept get them, from the answers
Lookups kept (Sanjuro’s docs/plans/2026-12-15-22-02-51-lookup-new-fields.md).

A walk of the lookup queue (`Walk("fill")`, once for each `VERSION`) goes through `videos` and queues, with the
reason "fill", each one with an OMDb match that isn't waiting in the queue already. Approved by the maintainer on
2026-12-15 (the plan's "Table scans and approvals"): the core walks `videos` by primary key in batches of `BATCH`, in
the background. Each batch reads its videos' `work_sources` by `video_id IN (...)` and their jobs by subject.

A job (`process`) fills the new fields that are still switched on, there and empty from its OMDb answer, and
replaces a Director that names two people in one value ("Ethan and Joel Coen", from the JSON import) or a Director
or Cast with a suffix alone ("Jr.") with the answer's (`apply.fill_new`). The answer is read from `lookup_cache` by
primary key whatever its age, and asked of OMDb (counted against its budget) only when none is kept; when there's
nothing left to write it reads no answer. Moved to the front, it runs as a lookup instead, which
fills them too (`apply.fill_empty`).
"""

from datetime import timedelta

from sqlalchemy import select

from sanjuro.plugin_api.models import Video, utcnow
from sanjuro.plugin_api.queue import Done, Failed as JobFailed, Item, Later
from . import apply, client as lookup_client, config as lookup_config, ctx, queue
from .client import Client, Failed, Resting
from .models import VideoSource
from .providers import PROVIDERS
from .providers.omdb import URL

NAME = "fill"
REASON = "fill"
# A new version walks again (new fields).
VERSION = 1
BATCH = 500
TURN = 4
PROVIDER = "omdb"
HOLDING = ("queued", "running", "held")


def version():
    return VERSION


def rows(ctx_, read, ids):
    """The videos of a batch to queue: an OMDb match, and no job waiting already."""
    matched = set(
        read.scalars(select(VideoSource.video_id).where(VideoSource.video_id.in_(ids), VideoSource.provider == PROVIDER))
    )
    if not matched:
        return []
    jobs = queue.handle().jobs_for(read, sorted(matched), kind="video")
    holding = {subject for (subject, _part), job in jobs.items() if job.state in HOLDING}
    return [Item(video_id, REASON, kind="video") for video_id in sorted(matched - holding)]


def _record(kind, ref):
    """A video's OMDb record: the kept answer, else OMDb's (raises Resting or Failed). None when it has none."""
    provider = PROVIDERS[PROVIDER]
    kind = "episode" if kind == "episode" else "movie"
    with ctx().read() as db:
        found, answer = lookup_client.kept(db, PROVIDER, URL, {"i": ref, "plot": "full"})
    if found:
        return provider.record_of(answer, kind) if answer else None
    return provider.record(Client(provider), ref, kind)


def process(job):
    """One video: its new fields filled, and its people mended, from its OMDb answer, read only when there's
    something to write."""
    cfg = lookup_config.read()
    with ctx().read() as db:
        video = db.get(Video, job.subject)
        if video is None:
            return Done("none", "It’s no longer in the library.")
        source = db.get(VideoSource, (video.id, PROVIDER))
        ref = source.ref if source is not None else None
        kind = video.kind
        wanted = bool(ref) and bool(apply.new_wanted(db, video, cfg))
    if not wanted:
        return Done("filled", None)
    try:
        record = _record(kind, ref)
    except Resting as rest:
        from .web import rest_text

        return Later(rest.until or utcnow() + timedelta(minutes=5), rest_text(rest))
    except Failed as error:
        return JobFailed(str(error))
    written = []
    if record is not None:
        with ctx().write() as db:
            video = db.get(Video, job.subject)
            if video is not None and video.kind == kind:
                written = apply.fill_new(db, video, record, cfg)
    return Done("filled", ", ".join(apply.LABELS[key].lower() for key in written) or None)
