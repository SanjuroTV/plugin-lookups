"""Library → Lookups → Settings: whether lookups run in the background, the providers (their keys, budgets, on or
off, and their state today), which provider is asked first for each kind, and what lookups fill.

Admins only. Reads: the settings by primary key `IN (...)`, each provider's row by key, the queue's and its walk's
rows by primary key. "Test" saves the form, then asks the provider for one known title (through `lookups.client`, so it counts and is cached).
"""

from flask import flash, redirect, request, url_for

from . import client as lookup_client, config as lookup_config, queue, walk, worker
from .client import Failed, Resting
from .providers import PROVIDERS
from sanjuro.plugin_api.models import utcnow
from .models import LookupProvider
from sanjuro.plugin_api.web import render_template, saved, superuser_required
from . import ctx
from .web import bp, providers_line, rest_text

# A title each provider surely has, for Test.
TESTS = {"omdb": ("tt0047478", "movie"), "tvmaze": ("1", "series")}


def _rows(db):
    return {key: lookup_client.state(db, key) for key in PROVIDERS}


@bp.route("/settings", methods=["GET", "POST"])
@superuser_required
def settings():
    if request.method == "POST":
        return _save(request.form)
    db = ctx().db()
    cfg = lookup_config.load(db)
    rows = {key: db.get(LookupProvider, key) for key in PROVIDERS}

    return render_template(
        "lookups/settings.html",
        cfg=cfg,
        providers=PROVIDERS,
        rows=rows,
        state=queue.handle().status(db),
        walking=queue.handle().walking(db, walk.NAME),
        status=dict((label, (text, ok)) for label, text, ok in providers_line(db)),
        given={key: lookup_client.given_key(key)[0] for key in PROVIDERS},
        kind_labels=lookup_config.KIND_LABELS,
        able_for={kind: [p for p in PROVIDERS.values() if kind in p.kinds] for kind in lookup_config.KIND_LABELS},
        today=utcnow().strftime("%Y-%m-%d"),
    )


def _save(form):
    action = form.get("action", "save")
    # Test saves the form first, so a key just typed is the one tested and nothing typed is lost.
    testing = action.removeprefix("test:") if action.startswith("test:") else None
    ctx().db().rollback()
    errors, fields = {}, {}
    with ctx().write() as db:
        cfg = lookup_config.load(db)
        was_on, before = cfg.enabled, worker.unanswerable(db, cfg)
        cfg.enabled = form.get("enabled") == "1"
        order = {}
        for kind in lookup_config.DEFAULT_ORDER:
            chosen = [form.get(f"order_{kind}_{n}", "") for n in range(len(PROVIDERS))]
            order[kind] = [k for k in chosen if k]
        cfg.order = lookup_config.clean_order(order)
        cfg.fill = {key: form.get(f"fill_{key}") == "1" for key in lookup_config.DEFAULT_FILL}
        turned_other_on = form.get("other") == "1" and not cfg.other
        cfg.other = form.get("other") == "1"
        lookup_config.save(db, cfg)
        for key, provider in PROVIDERS.items():
            row = lookup_client.state(db, key)
            row.enabled = form.get(f"{key}_enabled") == "1"
            if provider.needs_key and f"{key}_key" in form:
                typed = (form.get(f"{key}_key") or "").strip()
                if typed and not typed.startswith("•"):
                    if typed != row.api_key:
                        row.api_key = typed
                        # A new key: whatever was refused or used up may work now.
                        row.block_reason = row.blocked_until = None
                elif form.get(f"{key}_clear"):
                    row.api_key = None
                # Shown masked, as the page shows a stored key.
                fields[f"{key}_key"] = ("•" * 8 + row.api_key[-4:]) if row.api_key else ""
            raw = (form.get(f"{key}_budget") or "").strip()
            if raw == "":
                row.daily_budget = None
            elif raw.isdigit():
                row.daily_budget = int(raw)
                if row.block_reason == "budget":
                    row.block_reason = row.blocked_until = None
            else:
                errors[f"{key}_budget"] = f"{provider.label}’s requests a day must be a whole number."
        db.flush()
        # A key was added, or a provider turned on: what couldn't be looked up was never queued.
        now_able = bool(before - worker.unanswerable(db, cfg))
        if cfg.enabled and (not was_on or turned_other_on or now_able or form.get("walk")):
            walk.start(db)
    worker.wake()
    if testing is not None:
        for error in errors.values():
            flash(error)
        return _test(testing)
    if form.get("walk") and not cfg.enabled:
        return saved(url_for("lookups.settings"), errors, fields, "Turn on Automatic lookups first: they’re what goes through the library.")
    queued = form.get("walk") or (cfg.enabled and (not was_on or now_able))
    return saved(url_for("lookups.settings"), errors, fields, "Saved." + (" Movies and episodes with no match are being queued." if queued else ""))


def _test(key):
    provider = PROVIDERS.get(key)
    if provider is None:
        return redirect(url_for("lookups.settings"))
    ref, kind = TESTS[key]
    ctx().db().rollback()
    try:
        record = provider.record(lookup_client.Client(provider), ref, kind)
    except Resting as rest:
        flash(rest_text(rest))
    except Failed as error:
        flash(str(error))
    else:
        flash(f"{provider.label} answered: {record.title} ({record.year})." if record else f"{provider.label} answered, without the test title.")
    return redirect(url_for("lookups.settings"))
