"""Talking to a provider: one `Client` per provider, shared by the queue and by lookups from the editor.

- **Pacing:** at most one request per `min_interval_s` on this server, whichever process asks (the last one's time
  is in a small file per provider, locked while someone waits), and no more than the provider's daily
  budget, counted per UTC day in its `lookup_providers` row. The budget stops the queue; someone looking a title
  up by hand (any lookup made while serving a request) may go `hand_headroom` past it, which is what the budget
  leaves below the provider's own limit (OMDb's free 1,000).
- **Throttling:** HTTP 429 or 503 (with `Retry-After` honoured), or what a provider says means the same
  (OMDb's "Request limit reached!"), rests the provider: `blocked_until` is set and nothing is sent until then.
  Without a `Retry-After`, the rest starts at a minute and doubles each time, up to an hour; OMDb's daily limit
  rests it an hour, then one request sees whether it's back.
- **A rejected key** stops the provider until the key changes.
- **Failures** (timeouts, connection errors, other 5xx) back off the same way as throttling.
- **Answers are kept** in `lookup_cache` for `CACHE_DAYS`, so choosing, applying, or the next episode of a
  series costs nothing.

Reads and writes are by primary key: the provider's row, and the cache's `(provider, key)`. A client never runs
inside the caller's write transaction: it writes in short ones of its own, so call it before writing.
"""

import fcntl
import json
import os
import time
import urllib.parse
from datetime import datetime, timedelta

from flask import has_request_context
from sqlalchemy import delete, select

from sanjuro.plugin_api import fetch
from sanjuro.plugin_api.models import utcnow
from . import ctx
from .models import LookupCache, LookupProvider

TIMEOUT_S = 10
CACHE_DAYS = 30
FIRST_BACKOFF_S = 60
MAX_BACKOFF_S = 3600
# OMDb's daily limit: rest this long, then try one request.
LIMIT_REST_S = 3600



class Resting(Exception):
    """The provider isn't taking requests: throttled, out of today's requests, failing, or its key was refused."""

    def __init__(self, provider, until, reason):
        super().__init__(f"{provider} is resting ({reason}) until {until:%H:%M} UTC" if until else f"{provider}: {reason}")
        self.provider, self.until, self.reason = provider, until, reason


class Failed(Exception):
    """One request failed (a timeout, a broken connection, an error page); the provider backs off."""


def key_for(url, params):
    """A request's key in `lookup_cache`: the address and its parameters in order (the API key isn't one)."""
    params = dict(params or {})
    return url + ("?" + urllib.parse.urlencode(sorted(params.items())) if params else "")


def kept(db, provider_key, url, params):
    """`(found, answer)`: a provider's kept answer to a request, whatever its age (`Client` uses one only for
    `CACHE_DAYS`; the daily prune removes older ones), by `lookup_cache`'s primary key. `found` is False when none
    is kept; `answer` is None when the provider had nothing ("not found")."""
    row = db.get(LookupCache, (provider_key, key_for(url, params)))
    if row is None:
        return False, None
    try:
        return True, json.loads(row.body)
    except ValueError:
        return False, None


def transport():
    """The way out: the plugin API's `fetch`, which holds the plugin to the hosts its manifest names."""
    return fetch


def next_utc_day(now):
    return datetime(now.year, now.month, now.day) + timedelta(days=1)


def state(db, key):
    """The provider's row, made on first use."""
    row = db.get(LookupProvider, key)
    if row is None:
        row = LookupProvider(key=key, enabled=True, used_today=0, backoff_s=0)
        db.add(row)
        db.flush()
    return row


def given_key(key):
    """`(variable, key)`: the provider's key given in the server's environment, which is used before one typed in the
    settings, or `("", None)`. `SANJURO_OMDB_KEY` is what OMDb's was called before Lookups had versions of its own; it's
    read until version 2."""
    if value := ctx().settings.given(f"{key}_key"):
        return f"SANJURO_PLUGIN_LOOKUPS_{key.upper()}_KEY", value
    if key == "omdb" and (value := os.environ.get("SANJURO_OMDB_KEY")):
        return "SANJURO_OMDB_KEY", value
    return "", None


def api_key(row, provider):
    if not provider.needs_key:
        return None
    return given_key(provider.key)[1] or row.api_key or None


def resting(row, now):
    """Why the provider can't be asked now, as `(until, reason)`, or None."""
    if row.block_reason == "key":
        return None, "key"
    if row.blocked_until is not None and row.blocked_until > now:
        return row.blocked_until, row.block_reason or "throttled"
    return None


class Client:
    def __init__(self, provider, *, now=utcnow, sleep=time.sleep):
        self.provider = provider
        self.key = provider.key
        self.now = now
        self.sleep = sleep
        self.requests = 0  # sent by this client (not cached)

    # Asking

    def json(self, url, params=None, *, cache=True):
        """A provider's JSON answer, or None when it has nothing ("not found"). Raises Resting or Failed."""
        params = dict(params or {})
        cache_key = key_for(url, params)
        if cache:
            found = self._cached(cache_key)
            if found is not None:
                return json.loads(found)
        status, headers, body = self._send(url, params)
        meaning = self.provider.classify(status, body)
        if meaning is None:
            if status in (429, 503):
                meaning = "throttled"
            elif status == 404:
                meaning = "not_found"
            elif status in (401, 403):
                meaning = "key"
            elif status >= 400:
                meaning = "failed"
        if meaning in ("throttled", "limit"):
            self._throttled(headers.get("retry-after"), meaning)
        if meaning == "key":
            self._mark(block_reason="key", blocked_until=None, last_error="The API key was refused.")
            raise Resting(self.key, None, "key")
        if meaning == "failed":
            self._backoff(f"HTTP {status}")
            raise Failed(f"{self.provider.label} answered HTTP {status}.")
        try:
            text = body.decode("utf-8")
            data = json.loads(text) if meaning != "not_found" else None
        except (UnicodeDecodeError, ValueError):
            self._backoff("not JSON")
            raise Failed(f"{self.provider.label} sent something that isn’t JSON.") from None
        self._ok()
        if cache:
            self._store(cache_key, "null" if data is None else text)
        return data

    def image(self, url):
        """An image's bytes (a poster), or None. Not counted against the budget: it's the provider's CDN."""
        if not url or not url.startswith("https://"):
            return None
        try:
            status, headers, body = transport()(url, TIMEOUT_S)
        except (OSError, ValueError):
            return None
        kind = headers.get("content-type", "")
        return body if status == 200 and kind.startswith("image/") and body else None

    # Pacing and counting

    def _send(self, url, params):
        now = self.now()
        refused = None
        with ctx().write() as db:
            row = state(db, self.key)
            why = resting(row, now)
            secret = api_key(row, self.provider)
            today = now.strftime("%Y-%m-%d")
            if row.day != today:
                row.day, row.used_today = today, 0
            budget = row.daily_budget if row.daily_budget is not None else self.provider.daily_budget
            by_hand = has_request_context()
            if by_hand and why is not None and why[1] == "budget":
                why = None  # the queue's budget; the headroom is for this
            limit = budget + self.provider.hand_headroom if by_hand and budget is not None else budget
            if not row.enabled:
                refused = (None, "off")
            elif why is not None:
                refused = why
            elif self.provider.needs_key and not secret:
                refused = (None, "no_key")
            elif limit is not None and row.used_today >= limit:
                # Written, so the queue and the admin see it; it lifts at the next UTC day.
                row.blocked_until, row.block_reason = next_utc_day(now), "budget"
                refused = (row.blocked_until, "budget")
            else:
                row.used_today += 1
        if refused is not None:
            raise Resting(self.key, *refused)
        if secret:
            params = {**params, "apikey": secret}
        self._pace()
        self.requests += 1
        full = url + ("?" + urllib.parse.urlencode(params) if params else "")
        try:
            return transport()(full, TIMEOUT_S)
        except (OSError, ValueError) as error:
            self._backoff(type(error).__name__)
            raise Failed(f"{self.provider.label} didn’t answer ({type(error).__name__}).") from None

    def _pace(self):
        with open(ctx().files / f"last-{self.key}", "a+") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            file.seek(0)
            try:
                last = float(file.read())
            except ValueError:
                last = 0.0
            # No longer than the interval, in case the clock was set back.
            wait = min(last + self.provider.min_interval_s - time.time(), self.provider.min_interval_s)
            if wait > 0:
                self.sleep(wait)
            file.seek(0)
            file.truncate()
            file.write(str(time.time()))

    def _throttled(self, retry_after, meaning):
        now = self.now()
        with ctx().write() as db:
            row = state(db, self.key)
            if meaning == "limit":
                seconds, reason = LIMIT_REST_S, "limit"
            else:
                seconds = _seconds(retry_after, now)
                if seconds is None:
                    seconds = min(max(row.backoff_s * 2, FIRST_BACKOFF_S), MAX_BACKOFF_S)
                    row.backoff_s = seconds
                reason = "throttled"
            row.blocked_until, row.block_reason = now + timedelta(seconds=seconds), reason
            row.last_error = "Too many requests." if reason == "throttled" else "Out of today’s requests."
            until = row.blocked_until
        raise Resting(self.key, until, reason)

    def _backoff(self, why):
        now = self.now()
        with ctx().write() as db:
            row = state(db, self.key)
            row.backoff_s = min(max(row.backoff_s * 2, FIRST_BACKOFF_S), MAX_BACKOFF_S)
            row.blocked_until, row.block_reason = now + timedelta(seconds=row.backoff_s), "failing"
            row.last_error = why

    def _ok(self):
        with ctx().write() as db:
            row = state(db, self.key)
            row.backoff_s, row.last_ok_at, row.last_error = 0, self.now(), None
            if row.block_reason in ("throttled", "failing", "limit"):
                row.blocked_until = row.block_reason = None

    def _mark(self, **values):
        with ctx().write() as db:
            row = state(db, self.key)
            for name, value in values.items():
                setattr(row, name, value)

    # The cache

    def _cached(self, cache_key):
        with ctx().read() as read:
            row = read.get(LookupCache, (self.key, cache_key))
            if row is None or row.fetched_at < self.now() - timedelta(days=CACHE_DAYS):
                return None
            return row.body

    def _store(self, cache_key, body):
        with ctx().write() as db:
            row = db.get(LookupCache, (self.key, cache_key))
            if row is None:
                db.add(LookupCache(provider=self.key, key=cache_key, body=body, fetched_at=self.now()))
            else:
                row.body, row.fetched_at = body, self.now()


def _seconds(retry_after, now):
    """`Retry-After` as seconds from now (it may be a number or an HTTP date), or None."""
    if not retry_after:
        return None
    text = retry_after.strip()
    if text.isdigit():
        return min(int(text), MAX_BACKOFF_S * 24)
    try:
        from email.utils import parsedate_to_datetime

        when = parsedate_to_datetime(text).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None
    return max(0, (when - now).total_seconds())


def prune(now=None, batch=500):
    """Forget answers older than `CACHE_DAYS`: a range of `ix_lookup_cache_fetched`, `batch` at a time."""
    cutoff = (now or utcnow()) - timedelta(days=CACHE_DAYS)
    removed = 0
    while True:
        with ctx().write() as db:
            rows = db.execute(
                select(LookupCache.provider, LookupCache.key).where(LookupCache.fetched_at < cutoff).limit(batch)
            ).all()
            for provider, key in rows:
                db.execute(delete(LookupCache).where(LookupCache.provider == provider, LookupCache.key == key))
        removed += len(rows)
        if len(rows) < batch:
            return removed
