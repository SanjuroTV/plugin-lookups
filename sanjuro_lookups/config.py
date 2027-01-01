"""Lookup settings, the plugin's own (`ctx.settings`, read in one statement); each provider's own (its key, its
budget, on or off) are in `lookup_providers`. `enabled` is the switch for automatic lookups: looking a video up by
hand works whenever the plugin is on. It's on until someone turns it off."""

import json
from dataclasses import dataclass, field

from sqlalchemy import select

from . import ctx
from .providers import PROVIDERS

ENABLED = "background"
ORDER = "order"
FILL = "fill"
OTHER = "other"
KEYS = (ENABLED, ORDER, FILL, OTHER)
# The kinds looked up; other videos (`kind = 'video'`) only with `Config.other` on, as movies.
KINDS = ("movie", "episode")
OTHER_KIND = "video"

# For each kind, the providers asked, in order. The first with a value for a field gives it.
DEFAULT_ORDER = {"movie": ["omdb"], "series": ["tvmaze", "omdb"], "episode": ["tvmaze", "omdb"]}
# What lookups fill besides year, description, genres and director.
DEFAULT_FILL = {"cast": True, "writer": True, "country": True, "rated": True, "posters": True, "language": True}
KIND_LABELS = {"movie": "Movies", "series": "Series", "episode": "Episodes"}


@dataclass
class Config:
    enabled: bool = True
    order: dict = field(default_factory=lambda: {k: list(v) for k, v in DEFAULT_ORDER.items()})
    fill: dict = field(default_factory=lambda: dict(DEFAULT_FILL))
    # Look up other videos too (home videos, clips…). Off by default; while off they're never looked up.
    other: bool = False

    def looks_up(self, kind):
        """Whether videos of this kind are looked up at all."""
        return kind in KINDS or (kind == OTHER_KIND and self.other)

    def providers_for(self, kind):
        """The providers asked for a kind, in order, that can answer for it."""
        keys = self.order.get(kind) or DEFAULT_ORDER.get(kind, [])
        return [PROVIDERS[k] for k in keys if k in PROVIDERS and kind in PROVIDERS[k].kinds]


def clean_order(data):
    order = {k: list(v) for k, v in DEFAULT_ORDER.items()}
    if isinstance(data, dict):
        for kind in order:
            keys = data.get(kind)
            if isinstance(keys, list):
                order[kind] = [k for k in dict.fromkeys(keys) if k in PROVIDERS and kind in PROVIDERS[k].kinds]
    return order


def load(db):
    found = ctx().settings.many(db, KEYS)
    config = Config(enabled=found.get(ENABLED) != "false", other=found.get(OTHER) == "true")
    try:
        config.order = clean_order(json.loads(found.get(ORDER) or "null"))
    except ValueError:
        pass
    try:
        fill = json.loads(found.get(FILL) or "null")
        if isinstance(fill, dict):
            config.fill = {k: bool(fill.get(k, v)) for k, v in DEFAULT_FILL.items()}
    except ValueError:
        pass
    return config


def read():
    """The settings, in a session of their own (for the worker and the network side of a lookup)."""
    with ctx().read() as db:
        return load(db)


def save(db, config):
    ctx().settings.set(db, ENABLED, "true" if config.enabled else "false")
    ctx().settings.set(db, ORDER, json.dumps(config.order))
    ctx().settings.set(db, FILL, json.dumps(config.fill))
    ctx().settings.set(db, OTHER, "true" if config.other else "false")


def export(db):
    """For a backup: the settings and each provider's budget and on/off, never a key."""
    from .models import LookupProvider

    config = load(db)
    providers = {
        row.key: {"enabled": row.enabled, "daily_budget": row.daily_budget}
        for row in db.scalars(select(LookupProvider).where(LookupProvider.key.in_(list(PROVIDERS))))
    }
    return {"enabled": config.enabled, "order": config.order, "fill": config.fill, "other": config.other, "providers": providers}


def restore(db, data):
    """Merge a backup's lookup settings in. Returns whether anything changed."""
    from .models import LookupProvider

    if not isinstance(data, dict):
        return False
    before = export(db)
    config = load(db)
    if isinstance(data.get("enabled"), bool):
        config.enabled = data["enabled"]
    if isinstance(data.get("other"), bool):
        config.other = data["other"]
    if isinstance(data.get("order"), dict):
        config.order = clean_order(data["order"])
    if isinstance(data.get("fill"), dict):
        config.fill = {k: bool(data["fill"].get(k, v)) for k, v in config.fill.items()}
    save(db, config)
    for key, entry in (data.get("providers") or {}).items():
        row = db.get(LookupProvider, key) if key in PROVIDERS and isinstance(entry, dict) else None
        if row is None:
            continue
        if isinstance(entry.get("enabled"), bool):
            row.enabled = entry["enabled"]
        if entry.get("daily_budget") is None or (isinstance(entry["daily_budget"], int) and entry["daily_budget"] >= 0):
            row.daily_budget = entry.get("daily_budget")
    db.flush()
    return export(db) != before
