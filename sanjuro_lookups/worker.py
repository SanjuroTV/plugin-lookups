"""What the lookup queue needs of Lookups besides `engine.process`: which jobs may run now (`ready`: the first
provider each one's kind asks isn't resting, so a resting OMDb doesn't hold up TVmaze's series; the core looks at
50 jobs from the head), and once a day pruning the providers' cache (`daily`). The core runs the queue any time of
day, one job a turn (`plugin_api.queue`); providers pace themselves (`lookups.client`).

`flask plugins run lookups` takes one turn by hand, as under `bin/dev`.
"""

from sqlalchemy import select

from sanjuro.plugin_api.models import Video, utcnow
from sanjuro.plugin_api.queue import ASKED
from . import client as lookup_client, config as lookup_config, queue
from .models import LookupProvider
from .providers import PROVIDERS

LOOK_AHEAD = 50


def providers_state(db, now):
    """`{provider key: until or None}` for the resting ones ("key", "off", "no_key" rest with no end)."""
    found = {}
    rows = {row.key: row for row in db.scalars(select(LookupProvider).where(LookupProvider.key.in_(list(PROVIDERS))))}
    for key, provider in PROVIDERS.items():
        row = rows.get(key)
        if row is None:
            if provider.needs_key and not lookup_client.given_key(key)[1]:
                found[key] = None
            continue
        if not row.enabled:
            found[key] = None
            continue
        if provider.needs_key and not (row.api_key or lookup_client.given_key(key)[1]):
            found[key] = None
            continue
        why = lookup_client.resting(row, now)
        if why is not None:
            found[key] = why[0]
    return found


def unanswerable(db, cfg):
    """The kinds of video that can't be looked up until an admin does something: the provider asked first for them has no key,
    had it refused or is off. They aren't queued: the core looks at 50 jobs from the head, so that many of them would keep
    the others from their turn. One read of the providers."""
    rest = providers_state(db, utcnow())
    found = set()
    for kind in (*lookup_config.KINDS, lookup_config.OTHER_KIND):
        providers = cfg.providers_for("movie" if kind == lookup_config.OTHER_KIND else kind)
        if providers and providers[0].key in rest and rest[providers[0].key] is None:
            found.add(kind)
    return found


def ready(ctx, db, jobs):
    """`{job id: until, or False}` for the jobs whose first provider rests: one read of the providers, and the
    jobs' videos by primary key `IN (...)`."""
    now = utcnow()
    cfg = lookup_config.load(db)
    rest = providers_state(db, now)
    video_ids = [j.subject for j in jobs if j.kind == "video"]
    kinds = dict(db.execute(select(Video.id, Video.kind).where(Video.id.in_(video_ids))).all()) if video_ids else {}
    held = {}
    for job in jobs:
        if job.checkpoint or job.reason == "fill":
            continue  # queuing a matched series' episodes needs no provider; filling new fields reads a kept answer
        kind = "series" if job.kind == "series" else kinds.get(job.subject, "movie")
        # Other videos are looked up as movies (when they're looked up at all; else the job just finishes).
        providers = cfg.providers_for("movie" if kind == "video" else kind) if cfg.looks_up(kind) or kind == "series" else []
        if providers and providers[0].key in rest:
            until = rest[providers[0].key]
            held[job.id] = until if until is not None else False
    return held


def on(ctx, db):
    """Automatic lookups are on (its settings), or else only what someone asked for."""
    return lookup_config.load(db).enabled or ASKED


def daily(ctx):
    lookup_client.prune(utcnow())


def wake():
    queue.handle().wake()
