"""What the lookup queue needs of Lookups besides `engine.process`: which jobs may run now (`ready`: the first
provider each one's kind asks isn't resting, so a resting OMDb doesn't hold up TVmaze's series. The core looks at
50 jobs from the head, so those whose provider has no key or is at its limit go to the end of the queue), and once a day pruning the providers' cache (`daily`). The core runs the queue any time of
day, one job a turn (`plugin_api.queue`); providers pace themselves (`lookups.client`).

`flask plugins run lookups` takes one turn by hand, as under `bin/dev`.
"""

from sqlalchemy import select

from sanjuro.plugin_api.models import Video, utcnow
from sanjuro.plugin_api.queue import ASKED, MOVED
from . import client as lookup_client, config as lookup_config, queue
from .models import LookupProvider
from .providers import PROVIDERS

LOOK_AHEAD = 50
# The queue's second tier (`Queue.tiers`): after everything in the first.
LAST = 1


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


def cant_ask(db, now):
    """The providers with no key, or at their limit for now: what needs them goes to the end of the queue."""
    found = set()
    rows = {row.key: row for row in db.scalars(select(LookupProvider).where(LookupProvider.key.in_(list(PROVIDERS))))}
    for key, provider in PROVIDERS.items():
        row = rows.get(key)
        why = lookup_client.resting(row, now) if row is not None else None
        if provider.needs_key and not ((row is not None and row.api_key) or lookup_client.given_key(key)[1]):
            found.add(key)
        elif why is not None and why[1] in ("budget", "limit"):
            found.add(key)
    return found


def ready(ctx, db, jobs):
    """`{job id: until, or False}` for the jobs whose first provider rests: one read of the providers, and the
    jobs' videos by primary key `IN (...)`. Those that can't be asked about for want of a key or for a limit are moved to the end, once each,
    unless someone put them in front."""
    now = utcnow()
    cfg = lookup_config.load(db)
    rest, cant = providers_state(db, now), cant_ask(db, now)
    video_ids = [j.subject for j in jobs if j.kind == "video"]
    kinds = dict(db.execute(select(Video.id, Video.kind).where(Video.id.in_(video_ids))).all()) if video_ids else {}
    held, last = {}, {}
    for job in jobs:
        if job.checkpoint or job.reason == "fill":
            continue  # queuing a matched series' episodes needs no provider; filling new fields reads a kept answer
        kind = "series" if job.kind == "series" else kinds.get(job.subject, "movie")
        # Other videos are looked up as movies (when they're looked up at all; else the job just finishes).
        providers = cfg.providers_for("movie" if kind == "video" else kind) if cfg.looks_up(kind) or kind == "series" else []
        if providers and providers[0].key in rest:
            until = rest[providers[0].key]
            held[job.id] = until if until is not None else False
            if providers[0].key in cant and job.tier != LAST and job.reason not in (MOVED, ASKED):
                last.setdefault(job.kind, {})[job.subject] = LAST
                held[job.id] = now  # others are at the head now: look again at once
    for kind, tiers in last.items():
        queue.handle().retier(db, tiers, kind=kind)
    return held


def on(ctx, db):
    """Automatic lookups are on (its settings), or else only what someone asked for."""
    return lookup_config.load(db).enabled or ASKED


def daily(ctx):
    lookup_client.prune(utcnow())


def wake():
    queue.handle().wake()
