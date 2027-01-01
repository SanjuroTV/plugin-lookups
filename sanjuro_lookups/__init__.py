"""Lookups: what a video is, from online providers (OMDb, TVmaze), through one framework. A plugin
(Sanjuro’s docs/plans/2026-12-08-19-25-00-plugins.md); the feature's own plan is Sanjuro’s docs/plans/2026-11-30-22-06-44-metadata-lookups.md.

- `providers`: each provider; `client`: talking to one (pacing, budgets, throttling, the cache), through the
  plugin API's `fetch`, which holds it to the hosts below.
- `match`: picking the title a work is; `engine`: looking things up and running queued jobs.
- `apply`: writing what was found, through the core (`plugin_api.library`), and remembering the match
  (`work_sources`, `series_sources`).
- `fill`: **Fill new fields** (a second walk: the fields added since a record was matched, from the kept
  answers).
- `queue`, `walk`, `worker`: its queue's reasons, the backfill, and which jobs may run now (the queue itself is the
  core's: `QUEUE`); `engine.process` runs one job; `signals`: what queues a lookup on the core's events.
- `edits`: a person's edit, through the core's `changing`: a field they changed is theirs, and a later lookup
  leaves it alone.
- `web`, `admin`: its pages (the queue, looking a video or series up, the settings); `backup`.
"""

from sanjuro.plugin_api import Action, BackupSection, Change, Component, Event, NavItem, Part, Plugin, Queue, Read, Scan, Slot, Walk, Write
from . import models  # noqa: F401  (its tables, for the metadata)

NAME = "lookups"
# The release: `v` and this is its tag.
VERSION = "1.3.0"


def ctx():
    from sanjuro.plugin_api import context

    return context(NAME)


def _new_videos(ctx, db, video_ids=(), **_data):
    from . import signals

    signals.on_new_videos(db, video_ids)


def _copied(ctx, db, video_id, source_id, **_data):
    from . import signals

    signals.on_copied(db, video_id, source_id)


def _edits(name):
    def run(*args, **kwargs):
        from . import edits

        return getattr(edits, name)(*args, **kwargs)

    return run


def _lazy(module, name):
    """One of its functions, imported when it's first called (the manifest loads with the server)."""

    def run(*args, **kwargs):
        import importlib

        return getattr(importlib.import_module(f"{__name__}.{module}"), name)(*args, **kwargs)

    return run


def _reasons():
    from .queue import REASONS

    return REASONS


QUEUE = Queue(
    name="lookups",
    label="Lookups",
    verb="Looking up",
    description="Movies and episodes matched with online metadata. Only empty fields are filled by themselves.",
    subjects=("video", "series"),
    process=_lazy("engine", "process"),
    describe=_lazy("web", "describe"),
    outcome=_lazy("web", "outcome_text"),
    reasons=_reasons(),
    # What waits for its provider's key, its switch or its next day goes after everything else (`worker.ready`).
    tiers=("", "Waiting for its provider"),
    when="anytime",
    ready=_lazy("worker", "ready"),
    lookahead=50,
    attempts=3,
    backoff_s=(600, 1200),
    on=_lazy("worker", "on"),
    off_text="Automatic lookups are off; what you ask for is still looked up.",
    daily=_lazy("worker", "daily"),
    walks=(
        Walk("videos", "videos", "walk", _lazy("walk", "rows"), batch=500, per_turn=4, every="once"),
        Walk("fill", "videos", "fill", _lazy("fill", "rows"), batch=500, per_turn=4, every="once",
             version=_lazy("fill", "version"), again=True),
    ),  # fmt: skip
    parts=(
        Part("top", "lookups/_providers.html", _lazy("web", "providers_part")),
        Part("held", "lookups/_choices.html", _lazy("web", "choices_part")),
    ),
    noun=("lookup", "lookups"),
    who="edit",
    caught_up="Everything queued has been looked up",
    next_hint="In the order they’ll run. A series’ episodes follow it.",
)


def _status(ctx, db):
    from . import web

    return web.status_line(db)


def _blueprint():
    from . import admin  # noqa: F401  (its settings' routes)
    from .web import bp

    return bp



def _export(ctx, db, out):
    from . import backup

    return backup.export(db, out)


def _replace(ctx, db, section):
    from . import backup

    return backup.replace(db, section)


# The credits its providers ask for.
COMPONENTS = (
    Component(
        "TVmaze", "Series and episode details, posters", "CC BY-SA", "https://www.tvmaze.com",
        "https://creativecommons.org/licenses/by-sa/4.0/",
        about="Series and episode details, and series posters, come from TVmaze.",
    ),
    Component(
        "OMDb", "Movie and episode details, posters", "CC BY-NC 4.0", "https://www.omdbapi.com",
        "https://creativecommons.org/licenses/by-nc/4.0/",
        about="Movie and episode details, and posters, come from OMDb, for non-commercial use. OMDb is not endorsed "
        "by or affiliated with IMDb.",
    ),
)

PLUGIN = Plugin(
    name=NAME,
    label="Lookups",
    version=VERSION,
    description="Fills in what videos are, from OMDb and TVmaze.",
    in_short={
        "online": "Asks OMDb and TVmaze about your titles, and downloads posters.",
        "details": "Fills in what’s empty, such as the year, cast and poster.",
    },
    api="1.4",
    license="Apache-2.0",
    components=COMPONENTS,
    package=__name__,
    tables=("lookup_providers", "work_sources", "series_sources", "lookup_cache"),
    reads=(
        Read("videos", "each video's title, year, kind and details, to match it and fill what's empty"),
        Read("series", "each series' title and details"),
        Read("media_files", "each video's file, for its picture, and which video a backed-up match belongs to"),
        Read("fields", "the library's fields, to show what a lookup would fill"),
        Read("field_values", "the values videos have, to show what a lookup would fill"),
        Read("video_values", "which values each video has"),
    ),
    writes=(Write("details", "to fill in what a match says, such as the year, cast and poster"),),
    scans=(
        Scan(
            "walk", "videos",
            "turning automatic lookups on walks every video once, in keyset batches, to queue those with no match",
            "2026-11-30",
        ),
        Scan(
            "fill", "videos",
            "once for each version of Fill new fields, to give the videos matched before the fields Lookups added "
            "since",
            "2026-12-15",
        ),
    ),  # fmt: skip
    events=(
        Event("videos.added", _new_videos, "new videos, to look them up"),
        Event("videos.copied", _copied, "a copy of a video is matched with what the video was"),
    ),
    changes=Change(_edits("before_change"), _edits("after_change"), "a field a person changes is theirs: a later lookup leaves it alone"),
    queues=(QUEUE,),
    hosts=(
        ("www.omdbapi.com", "to look up movies and episodes (with an API key)"),
        ("api.tvmaze.com", "to look up series and episodes"),
        ("static.tvmaze.com", "to download series' posters"),
        ("m.media-amazon.com", "to download OMDb's posters"),
        ("ia.media-imdb.com", "to download OMDb's older posters"),
    ),
    nav=(NavItem("lookups", "Lookups", "lookups.queue", "edit", (
        "lookups.settings", "lookups.video", "lookups.video_compare", "lookups.video_apply", "lookups.series",
        "lookups.series_compare", "lookups.series_apply", "lookups.queue_videos", "lookups.choose",
    )),),  # fmt: skip
    settings_page="lookups.settings",
    status=_status,
    slots=(Slot("video_edit", "lookups/_video.html", _edits("video_panel"), "A Look up panel on a video’s edit page"),),
    actions=(
        Action("series", "Look up this series…", "lookups.series", fills=("description",), icon="search"),
        Action("metadata_bulk", "Look up online, first in line", "lookups.queue_videos"),
        Action("fix_up", "Lookups", "lookups.queue",
               description="Metadata from OMDb and TVmaze: the queue, and the matches waiting for a choice."),
    ),  # fmt: skip
    sources={"lookup:omdb": "OMDb", "lookup:tvmaze": "TVmaze"},
    page_data={"watch": _edits("watch_data")},
    scripts=("js/lookups.js",),
    stylesheet="css/lookups.css",
    backup=BackupSection(1, _export, _replace, "its settings and providers’ keys, and what each record and series was matched with"),
    blueprint=_blueprint,
)
