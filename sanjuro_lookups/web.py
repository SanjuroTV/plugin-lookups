"""Metadata lookups for library editors: how its queue's jobs are shown on the core's queue page (Library →
Lookups: its providers, Needs a choice, Up next, Recently looked up), choosing for a held job, and looking one video
or series up by hand from its metadata.

Reads: the queue's row by primary key; the videos and series shown by primary key `IN (...)`; each provider's row by key.
A lookup by hand asks the providers (through `lookups.client`, outside any write transaction), then writes in one.
Looking a movie or a series up by hand opens a comparison page: each field, now and from the provider, to tick
(and for a series, whether to look up its episodes too). The series and work are read by primary key.
"""

from flask import Blueprint, abort, flash, jsonify, redirect, request, url_for
from sqlalchemy import select

from sanjuro.plugin_api import library
from sanjuro.plugin_api.models import Series, Video, utcnow
from sanjuro.plugin_api.queue import Shown
from sanjuro.plugin_api.web import (
    decode_ids, edit_url, editor_required, format_local, render_template, safe_next, series_still, video_still,
)  # fmt: skip
from . import apply, config as lookup_config, ctx, engine as lookup_engine, match, queue, worker
from .client import Failed, Resting
from .models import LookupProvider, VideoSource
from .providers import PROVIDERS, get as provider_named

bp = Blueprint("lookups", __name__)

OUTCOMES = {
    "matched": "Matched",
    "no_match": "No match",
    "failed": "Couldn’t look up",
    "none": "Not looked up",
    "series": "Waits for its series",
    "filled": "New fields",
}
REST_REASONS = {
    "throttled": "is resting after too many requests",
    "limit": "is out of today’s requests",
    "budget": "has used today’s requests",
    "failing": "isn’t answering",
    "key": "refused its API key",
    "no_key": "has no API key yet",
    "off": "is turned off",
}


def rest_text(rest):
    label = PROVIDERS[rest.provider].label if rest.provider in PROVIDERS else rest.provider
    text = f"{label} {REST_REASONS.get(rest.reason, 'is resting')}"
    if rest.until is not None:
        text += f" until {format_local(rest.until, 'time')}"
    if rest.reason in ("key", "no_key", "off"):
        text += " (Library → Lookups → Settings)"
    return text + "."


def providers_line(db):
    """Each provider's state for the page: `[(label, text, is_ok)]`."""
    now = utcnow()
    resting = worker.providers_state(db, now)
    rows = {key: db.get(LookupProvider, key) for key in PROVIDERS}
    shown = []
    for key, provider in PROVIDERS.items():
        row = rows.get(key)
        used = row.used_today if row is not None and row.day == now.strftime("%Y-%m-%d") else 0
        budget = row.daily_budget if row is not None and row.daily_budget is not None else provider.daily_budget
        if key in resting:
            until = resting[key]
            reason = row.block_reason if row is not None else None
            if row is not None and not row.enabled:
                text = "off"
            elif until is None:
                text = "refused its key" if reason == "key" else "needs a key"
            else:
                text = f"resting until {format_local(until, 'time')}"
            shown.append((provider.label, text, False))
        else:
            shown.append((provider.label, f"{used:,} of {budget:,} today" if budget else f"{used:,} today", True))
    return shown


def status_line(db):
    """Plugins › Manage's line: the queue and whether it runs, from its queue's row by primary key; a warning for a
    provider that can't be asked (no key, a refused one)."""
    cfg = lookup_config.load(db)
    s = queue.handle().status(db)
    parts = [f"{s.queued:,} waiting" if s.queued else "Nothing waiting"]
    if s.held:
        parts.append(f"{s.held:,} need a choice")
    parts.append("in the background" if cfg.enabled else "automatic lookups off")
    stuck = [f"{label} {text}" for label, text, ok in providers_line(db) if not ok and text in ("needs a key", "refused its key")]
    return " · ".join(parts), ("; ".join(stuck) or None)


def _subjects(db, jobs):
    """The videos and series jobs are about: two statements for any number of jobs."""
    video_ids = [j.subject for j in jobs if j.kind == "video"]
    series_ids = {j.subject for j in jobs if j.kind == "series"}
    videos = {v.id: v for v in db.scalars(select(Video).where(Video.id.in_(video_ids)))} if video_ids else {}
    series_ids |= {v.series_id for v in videos.values() if v.series_id}
    series = {s.id: s for s in db.scalars(select(Series).where(Series.id.in_(series_ids)))} if series_ids else {}
    return series, videos


KINDS = {"movie": "Movie", "episode": "Episode", "video": "Other video"}


def describe(ctx_, db, jobs):
    """How the queue page shows each job: the work (with its series and episode) or the series, a video's still."""
    series, videos = _subjects(db, jobs)
    shown = {}
    for job in jobs:
        if job.kind == "series":
            show = series.get(job.subject)
            if show is None:
                continue
            note = "Series" + (" · queuing its episodes" if job.checkpoint else "")
            shown[job.id] = Shown(show.title, image=series_still(show), note=note, link=edit_url("series", show.id))
            continue
        video = videos.get(job.subject)
        if video is None:
            continue
        title = video.title
        if video.series_id and video.series_id in series:
            title = f"{series[video.series_id].title} · S{video.season_no:02}E{video.episode_no:02} · {video.title}"
        note = KINDS.get(video.kind, "") + (f" · {video.year}" if video.year else "")
        link = url_for("lookups.video", video_id=video.id) if job.outcome == "no_match" else None
        shown[job.id] = Shown(title, image=video_still(video), note=note, link=link)
    return shown


def outcome_text(ctx_, job):
    """What a finished job came to, and whether it's a problem."""
    text = OUTCOMES.get(job.outcome)
    if text is None:
        return None
    return (f"{text}: {job.detail}" if job.detail else text), job.outcome not in ("matched", "none", "series", "filled")


def providers_part(ctx_, db, jobs):
    """The queue page's line about each provider (a part above Up next)."""
    return {"providers": providers_line(db)}


def choices_part(ctx_, db, jobs):
    """Needs a choice: the held jobs' candidates, with what each is about."""
    if not jobs:
        return None
    series, videos = _subjects(db, jobs)
    return {
        "series": series, "videos": videos,
        "provider_labels": {k: p.label for k, p in PROVIDERS.items()}, "kinds": KINDS,
    }  # fmt: skip


def _answer(done, message):
    """What a choice says back: JSON for the page's script (lookups.js), which takes the job's row away when it's
    `done` and updates the totals in place; otherwise a flash and the page again. The totals are the queue's row,
    by primary key."""
    if request.headers.get("X-Requested-With") == "fetch":
        db = ctx().db()
        db.rollback()
        state = queue.handle().status(db)
        return jsonify(done=done, message=message, queued=state.queued, choose=state.held), 200 if done else 409
    flash(message)
    return redirect(safe_next(request.form.get("next")) or url_for("lookups.queue"))


@bp.post("/<int:job_id>/choose")
@editor_required
def choose(job_id):
    """A candidate picked for a held job, an IMDb id pasted, or None of these."""
    form = request.form
    db = ctx().db()
    job = queue.handle().job(db, job_id)
    if job is None:
        abort(404)
    if form.get("action") == "none":
        db.rollback()
        with ctx().write() as writing:
            queue.handle().finish(writing, job_id, "no_match", "None of the candidates.")
        return _answer(True, "Left as it is.")
    provider_key, ref = request.values.get("provider", ""), form.get("ref", "")
    if form.get("imdb") is not None:
        ref = match.imdb_id(form.get("imdb"))
        if ref is None:
            return _answer(False, "That isn’t an IMDb id or link (they look like tt0047478).")
        provider_key = "omdb"
        if job.kind == "series":
            # A series: TVmaze by its IMDb id when it's first in line.
            cfg = lookup_config.load(db)
            first = cfg.providers_for("series")[0] if cfg.providers_for("series") else None
            if first is not None and first.key != "omdb":
                try:
                    found = first.find(lookup_engine.Client(first), {"imdb": ref})
                except (Resting, Failed):
                    found = None
                if found:
                    provider_key, ref = first.key, found
    if provider_named(provider_key) is None or not ref:
        abort(400)
    db.rollback()
    try:
        outcome = lookup_engine.choose(job_id, provider_key, ref, ctx().user_id)
    except Resting as rest:
        return _answer(False, rest_text(rest))
    except Failed as error:
        return _answer(False, str(error))
    worker.wake()
    return _answer(True, "Matched." if outcome == "matched" else "That title has nothing to read.")


# Looking one video up by hand


def _video_or_404(db, video_id):
    video = db.get(Video, video_id)
    if video is None:
        abort(404)
    return video


@bp.get("/videos/<video:video_id>")
@editor_required
def video(video_id):
    """Search for what a video is: candidates from the first provider for its kind, or, for an episode whose
    series is matched, its record through the series."""
    db = ctx().db()
    video = _video_or_404(db, video_id)
    cfg = lookup_config.load(db)
    sources = apply.sources_of(db, video.id)
    series_refs = {p: r.ref for p, r in apply.series_sources_of(db, video.series_id).items()} if video.series_id else {}
    q = (request.args.get("q") or "").strip()
    year = request.args.get("year", type=int)
    candidates, problem = [], None
    imdb = match.imdb_id(q)
    if imdb and cfg.looks_up(video.kind) and video.kind != "episode":
        # An IMDb id or link typed as the title: that title, on OMDb.
        return redirect(url_for("lookups.video_compare", video_id=video_id, provider="omdb", ref=imdb))
    if not cfg.looks_up(video.kind):
        problem = "Other videos aren’t looked up. They can be, with Look up other videos in Library → Lookups → Settings."
    elif video.kind == "episode":
        # Episodes are found through their series.
        if series_refs:
            return redirect(url_for("lookups.video_compare", video_id=video_id, episode=1))
    else:
        providers = cfg.providers_for("movie")
        if providers:
            db.rollback()
            try:
                candidates = lookup_engine.search(providers[0], q or video.title, "movie", year if q else (year or video.year))
            except Resting as rest:
                problem = rest_text(rest)
            except Failed as error:
                problem = str(error)
            db = ctx().db()
            video = _video_or_404(db, video_id)
    already = _already(db, candidates)
    return render_template(
        "lookups/video.html",
        looked_up=cfg.looks_up(video.kind),
        video=video,
        q=q or ("" if video.kind == "episode" else video.title),
        year=year if q else (year or (video.year if video.kind != "episode" else None)),
        candidates=candidates,
        problem=problem,
        sources=sources,
        already=already,
        provider_labels={k: p.label for k, p in PROVIDERS.items()},
        series_matched=bool(series_refs),
    )


def _already(db, candidates):
    """`{(provider, ref): video id}` for candidates some video already matched: `ix_work_sources_ref` per provider."""
    found = {}
    by_provider = {}
    for c in candidates:
        by_provider.setdefault(c.provider, []).append(c.ref)
    for provider, refs in by_provider.items():
        for row in db.scalars(select(VideoSource).where(VideoSource.provider == provider, VideoSource.ref.in_(refs))):
            found[(row.provider, row.ref)] = row.video_id
    return found


def _record_for(db, video, args):
    """`(record, problem)` for the compare page: one provider's title, or an episode through its series."""
    cfg = lookup_config.load(db)
    if not cfg.looks_up(video.kind):
        return None, "Other videos aren’t looked up (Library → Lookups → Settings)."
    if args.get("episode"):
        refs = {p: r.ref for p, r in apply.series_sources_of(db, video.series_id).items()} if video.series_id else {}
        if not refs:
            return None, "Its series isn’t matched yet: look the series up first."
        db.rollback()
        found = lookup_engine.find_episode(cfg, video, refs)
        return found.record, None if found.record else "Its series has no episode with this season and number, and no special with this title."
    provider = provider_named(args.get("provider", ""))
    ref = args.get("ref", "")
    if provider is None or not ref:
        abort(404)
    db.rollback()
    record, _records = lookup_engine.read(cfg, "movie" if video.kind != "series" else "series", provider, ref)
    return record, None if record else "The provider has nothing for that title."


@bp.get("/videos/<video:video_id>/compare")
@editor_required
def video_compare(video_id):
    db = ctx().db()
    video = _video_or_404(db, video_id)
    try:
        record, problem = _record_for(db, video, request.args)
    except Resting as rest:
        record, problem = None, rest_text(rest)
    except Failed as error:
        record, problem = None, str(error)
    db = ctx().db()
    video = _video_or_404(db, video_id)
    cfg = lookup_config.load(db)
    shown, unmapped = apply.proposals(db, video, record, cfg) if record else ([], [])
    poster = apply.poster_offer(video, record, cfg, url_for("browse.video_poster", video_id=video.id, v=library.art_token(video.art_poster)))
    return render_template(
        "lookups/video_compare.html",
        video=video,
        record=record,
        problem=problem,
        shown=shown,
        poster=poster,
        unmapped=unmapped,
        args=request.args,
        provider_labels={k: p.label for k, p in PROVIDERS.items()},
        languages=dict(lookup_languages()),
    )


def _poster(cfg, record, form):
    """The provider's poster's bytes when the Poster row was ticked, fetched outside any transaction; else None."""
    if not form.get("use_poster"):
        return None
    ctx().db().rollback()
    return lookup_engine.fetch_poster(record)


def _remove(values):
    """Delete the files of posters a change replaced, once it's committed."""
    library.remove_art(values)


def lookup_languages():
    return library.LANGUAGE_CHOICES


@bp.post("/videos/<video:video_id>/apply")
@editor_required
def video_apply(video_id):
    form = request.form
    db = ctx().db()
    video = _video_or_404(db, video_id)
    try:
        record, problem = _record_for(db, video, form)
    except (Resting, Failed) as error:
        record, problem = None, rest_text(error) if isinstance(error, Resting) else str(error)
    if record is None:
        flash(problem or "Nothing to use.")
        return redirect(url_for("manage.video_edit", video_id=video_id))
    keys = [key for key, _label in apply.FIELDS if form.get(f"use_{key}")]
    cfg = lookup_config.read()
    poster = _poster(cfg, record, form)
    if poster:
        keys.append("poster")
    replaced = []
    with ctx().write() as writing:
        video = writing.get(Video, video_id)
        written = apply.apply(writing, video, record, keys, cfg, poster=poster, replaced=replaced)
        queue.forget(writing, video_id=video.id)
    _remove(replaced)
    labels = [apply.LABELS[k].lower() for k in written]
    flash(f"Used {', '.join(labels)} from {PROVIDERS[record.provider].label}." if labels else f"Matched with {PROVIDERS[record.provider].label}; nothing changed.")
    return redirect(url_for("manage.video_edit", video_id=video_id))


# Looking a series up by hand


@bp.get("/series/<series:series_id>")
@editor_required
def series(series_id):
    db = ctx().db()
    series = db.get(Series, series_id)
    if series is None:
        abort(404)
    cfg = lookup_config.load(db)
    q = (request.args.get("q") or series.title).strip()
    candidates, problem = [], None
    providers = cfg.providers_for("series")
    if providers:
        db.rollback()
        try:
            candidates = lookup_engine.search(providers[0], q, "series", request.args.get("year", type=int))
        except Resting as rest:
            problem = rest_text(rest)
        except Failed as error:
            problem = str(error)
        db = ctx().db()
        series = db.get(Series, series_id)
    return render_template(
        "lookups/series.html",
        series=series,
        q=q,
        candidates=candidates,
        problem=problem,
        sources=apply.series_sources_of(db, series_id),
        provider_labels={k: p.label for k, p in PROVIDERS.items()},
    )


def _series_or_404(db, series_id):
    series = db.get(Series, series_id)
    if series is None:
        abort(404)
    return series


def _series_record(db, cfg, args):
    """`(record, records, problem)` for a series' comparison page: the title picked, or an IMDb id pasted."""
    if args.get("imdb") is not None:
        provider, ref = provider_named("omdb"), match.imdb_id(args.get("imdb"))
        if ref is None:
            return None, [], "That isn’t an IMDb id or link (they look like tt0047478)."
    else:
        provider, ref = provider_named(args.get("provider", "")), args.get("ref", "")
        if provider is None or not ref:
            abort(404)
    db.rollback()
    try:
        record, records = lookup_engine.read(cfg, "series", provider, ref)
    except Resting as rest:
        return None, [], rest_text(rest)
    except Failed as error:
        return None, [], str(error)
    return record, records, None if record else "The provider has nothing for that title."


@bp.get("/series/<series:series_id>/compare")
@editor_required
def series_compare(series_id):
    """What a series lookup would write, field by field, to tick; and whether to look up its episodes too."""
    db = ctx().db()
    _series_or_404(db, series_id)
    cfg = lookup_config.load(db)
    record, _records, problem = _series_record(db, cfg, request.args)
    db = ctx().db()
    series = _series_or_404(db, series_id)
    shown = apply.series_proposals(series, record, cfg) if record else []
    poster = apply.poster_offer(series, record, cfg, url_for("browse.series_poster", series_id=series.id, v=library.art_token(series.art_poster)))
    return render_template(
        "lookups/series_compare.html",
        series=series,
        record=record,
        problem=problem,
        shown=shown,
        poster=poster,
        args={k: v for k, v in request.args.items() if k in ("provider", "ref", "imdb")},
        provider_labels={k: p.label for k, p in PROVIDERS.items()},
        languages=dict(lookup_languages()),
    )


@bp.post("/series/<series:series_id>/apply")
@editor_required
def series_apply(series_id):
    form = request.form
    db = ctx().db()
    _series_or_404(db, series_id)
    cfg = lookup_config.read()
    record, records, problem = _series_record(db, cfg, form)
    if record is None:
        flash(problem or "Nothing to use.")
        return redirect(url_for("lookups.series", series_id=series_id))
    keys = [key for key, _label in apply.SERIES_FIELDS if form.get(f"use_{key}")]
    poster = _poster(cfg, record, form)
    if poster:
        keys.append("poster")
    episodes = form.get("episodes") == "1"
    replaced = []
    with ctx().write() as writing:
        series = writing.get(Series, series_id)
        written = apply.apply_series_fields(writing, series, record, keys, cfg, poster=poster, replaced=replaced)
        for other in records[1:]:
            apply.remember_series(writing, series_id, other.provider, other.ref)
        if episodes:
            # Matched: the queue queues its episodes from this job's checkpoint (`engine.queue_episodes`).
            queue.enqueue(writing, [("series", series_id, "moved")], user_id=ctx().user_id)
            job = queue.job_for(writing, series_id=series_id)
            if job is not None and job.state != "running":
                queue.handle().again(writing, job.id, ctx().user_id, checkpoint={"cursor": [], "detail": ", ".join(written) or None})
        else:
            queue.forget(writing, series_id=series_id)
    _remove(replaced)
    label = PROVIDERS[record.provider].label
    used = [apply.LABELS[k].lower() for k in written]
    text = f"Used {', '.join(used)} from {label}." if used else f"Matched with {label}; nothing changed."
    if episodes:
        worker.wake()
        text += " Its episodes are looked up next, in Library → Plugins → Lookups."
    flash(text)
    return redirect(url_for("manage.series_edit", series_id=series_id))


@bp.post("/queue-videos")
@editor_required
def queue_videos():
    """The Metadata list's "Look up online, first in line": the ticked videos' records (shared ones once) go to the
    front of the queue."""
    ids = decode_ids("video", request.form.getlist("video_id"))
    back = safe_next(request.form.get("next")) or url_for("lookups.queue")
    if not ids:
        flash("Tick some videos first.")
        return redirect(back)
    ctx().db().rollback()
    with ctx().write() as db:
        cfg = lookup_config.load(db)
        videos = list(db.scalars(select(Video).where(Video.id.in_(ids))))
        video_ids = list(dict.fromkeys(v.id for v in videos if cfg.looks_up(v.kind)))
        queue.enqueue(db, [("video", w, "moved") for w in video_ids], user_id=ctx().user_id)
    skipped = len(videos) - len(video_ids)
    worker.wake()
    flash(
        f"Queued {len(video_ids)} for lookup, first in line in Library → Plugins → Lookups."
        + (f" {skipped} other video{'' if skipped == 1 else 's'} left out (Look up other videos is off)." if skipped and not cfg.other else "")
    )
    return redirect(back)
