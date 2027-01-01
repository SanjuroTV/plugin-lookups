"""The lookup queue: the core's (`ctx.queue("lookups")`, `plugin_api.queue`), declared in the manifest. A job is a
video (a movie, an episode or another video: subject kind "video") or a series ("series"); what's here is Lookups'
own: its reasons, and when a finished job is queued again. "held" jobs wait for someone to choose among candidates
(`data["candidates"]`); a matched series queues its episodes from its checkpoint.

Reads: the queue's jobs by subject (the core's, keyed); nothing here counts the queue.
"""

from sanjuro.plugin_api import Reason
from sanjuro.plugin_api.queue import Item
from . import ctx

NAME = "lookups"
REASONS = (
    Reason("series", "With its series", "watching"),
    Reason("new", "New from a scan", "new"),
    Reason("watched", "Watched before", "featured"),
    # **Fill new fields** (`fill`): before the rest of the library, since it costs nothing while the answers are
    # kept, and they're kept for 30 days.
    Reason("fill", "New fields"),
    Reason("library", "Library"),
    Reason("other", "Other video"),
    # Nobody can answer these yet: OMDb without a key, which is all that movies have. They come last, or the 50 jobs that the
    # core looks at from the head would all be movies, and TVmaze would never get to the series.
    Reason("stuck", "Waiting for its provider"),
)
# Tries before a job that keeps failing is given up ("couldn't look up"), and how long it waits between them.
ATTEMPTS = 3
BACKOFF_S = (600, 1200)
# Reasons that queue a finished job again: someone asked, or its series was just matched.
AGAIN = ("moved", "asked", "series")


def handle():
    return ctx().queue(NAME)


def enqueue(db, entries, now=None, user_id=None):
    """Queue videos or series, or move them up: `entries` is `[("video" | "series", id, reason)]`, in the order they
    run when their bands are equal. Queued jobs keep the better rank; held ones stay (someone has to choose);
    finished ones are queued again only when `reason` is "moved" (by someone), "asked" (its series was) or "series" (its series was just
    matched). Returns how many jobs were added or moved."""
    again = [Item(i, reason, kind=kind) for kind, i, reason in entries if reason in AGAIN]
    rest = [Item(i, reason, kind=kind) for kind, i, reason in entries if reason not in AGAIN]
    touched = 0
    if rest:
        touched += handle().enqueue(db, rest, now=now, user_id=user_id)
    if again:
        touched += handle().enqueue(db, again, again=True, now=now, user_id=user_id)
    return touched


def job_for(db, *, video_id=None, series_id=None):
    kind, subject = ("video", video_id) if video_id is not None else ("series", series_id)
    return handle().jobs_for(db, [subject], kind=kind).get((subject, 0))


def forget(db, *, video_id=None, series_id=None):
    """Take a video or series out of the queue (it's been looked up by hand, or deleted)."""
    kind, subject = ("video", video_id) if video_id is not None else ("series", series_id)
    handle().forget(db, [subject], kind=kind)
