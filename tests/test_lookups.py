"""Lookups: the client (pacing, budgets, throttling, the cache), OMDb and TVmaze, matching, filling only
what's empty, the queue and its screens (Sanjuro’s docs/plans/2026-11-30-22-06-44-metadata-lookups.md)."""

import json
import time
import shutil
import subprocess
import urllib.parse
from datetime import datetime, timedelta

import pytest
from sqlalchemy import event, text

from sanjuro import public_ids
from sanjuro.db import engine, get_db, write_transaction
from sanjuro.library import art, meta
from sanjuro.models import Series, Video, utcnow
from sanjuro.queues import ASKED, registry, runner, store, walks

from sanjuro_lookups import QUEUE, client as lookup_client, config as lookup_config, engine as lookup_engine, match, queue, signals, walk
from sanjuro_lookups.base import Candidate
from sanjuro_lookups.client import Client, Failed, Resting
from sanjuro_lookups.models import LookupProvider, SeriesSource, VideoSource
from sanjuro_lookups.providers import PROVIDERS
from tests.conftest import PASSWORD, new_client, signup
from tests.library_helpers import add_video
from tests.queue_helpers import Unstopped
from tests.test_backup import by_path, make_backup, restore
from tests.test_scan import Probe, put, run_scan

KEY = "lookups.lookups"
KEY_VARIABLE = "SANJURO_PLUGIN_LOOKUPS_OMDB_KEY"


def turn():
    """One turn of the lookup queue, as the server takes it (its walk first): what the job came to, or why nothing
    ran ("empty", "resting", "paused", "off"). Inside an app context."""
    from sanjuro.plugin_host import state as plugin_state

    bound = registry.get(KEY)
    db = get_db()
    db.rollback()
    plugin_state.refresh(db)
    state = runner.decide(db, bound)
    db.rollback()
    if state != "run":
        return state
    asked_only = runner.switch(db, bound) == ASKED
    db.rollback()
    if not asked_only:
        walks.turn(bound, runner.local_now())
    with write_transaction() as w:
        job, soonest = store.claim(w, bound, utcnow(), lambda jobs: bound.call(bound.spec.ready, w, jobs), asked_only)
    if job is None:
        return "resting" if soonest else "empty"
    run = Unstopped(bound, job)
    outcome = bound.call(bound.spec.process, job, run)
    runner.apply(bound, job, outcome, run, 1.0)
    return getattr(outcome, "outcome", type(outcome).__name__.lower())


def jobs(db, state="queued"):
    return store.page(db, KEY, state)


def job_for(db, video_id=None, series_id=None):
    return queue.job_for(db, video_id=video_id, series_id=series_id)


def status():
    db = get_db()
    db.rollback()
    return store.status(db, KEY)

OMDB, TVMAZE = PROVIDERS["omdb"], PROVIDERS["tvmaze"]

ALIEN = {
    "Response": "True", "Title": "Alien", "Year": "1979", "Type": "movie", "imdbID": "tt0078748",
    "Plot": "The crew of a commercial spacecraft meets a deadly lifeform.", "Genre": "Horror, Sci-Fi, Kaiju",
    "Director": "Ridley Scott", "Actors": "Sigourney Weaver, Tom Skerritt, John Hurt, Veronica Cartwright",
    "Language": "English", "Poster": "N/A",
}  # fmt: skip
SHOW = {
    "id": 7, "name": "The Wire", "premiered": "2002-06-02", "ended": "2008-03-09", "language": "English",
    "genres": ["Drama", "Crime"], "summary": "<p>Baltimore, <b>seen</b> whole.</p>", "image": None,
    "externals": {"imdb": "tt0306414"}, "network": {"name": "HBO"},
    "_embedded": {"cast": [{"person": {"name": "Dominic West"}}, {"person": {"name": "Idris Elba"}}]},
}  # fmt: skip
EPISODES = [
    {"id": 70, "season": 1, "number": 1, "name": "The Target", "summary": "<p>McNulty starts something.</p>", "airdate": "2002-06-02"},
    {"id": 71, "season": 1, "number": 2, "name": "The Detail", "summary": "<p>A new detail.</p>", "airdate": "2002-06-09"},
]  # fmt: skip


class Transport:
    """Answers by URL path and query (the API key left out); records every request."""

    def __init__(self):
        self.answers = {}
        self.sent = []

    def on(self, url, params=None, body=None, status=200, headers=None):
        self.answers[self.key(url, params or {})] = (status, headers or {}, body)

    @staticmethod
    def key(url, params):
        return url + "?" + urllib.parse.urlencode(sorted((k, str(v)) for k, v in params.items() if k != "apikey"))

    def __call__(self, url, timeout, headers=None):
        base, _, query = url.partition("?")
        params = dict(urllib.parse.parse_qsl(query))
        self.sent.append((base, params))
        found = self.answers.get(self.key(base, params))
        if found is None:
            if "omdbapi" in base:
                return 200, {}, json.dumps({"Response": "False", "Error": "Movie not found!"}).encode()
            return 404, {}, b"{}"
        status, headers, body = found
        if isinstance(body, Exception):
            raise body
        return status, headers, body if isinstance(body, bytes) else json.dumps(body).encode()


@pytest.fixture
def app(server):
    return server()


@pytest.fixture
def net(app, monkeypatch):
    found = Transport()
    app.config["OUTSIDE_TRANSPORT"] = found
    monkeypatch.setenv(KEY_VARIABLE, "test-key")
    for provider in PROVIDERS.values():
        provider.min_interval_s = 0
    yield found


def turn_on(app, **fill):
    with app.app_context(), write_transaction() as db:
        cfg = lookup_config.load(db)
        cfg.enabled = True
        cfg.fill.update({"posters": False, **fill})
        lookup_config.save(db, cfg)


def turn_off(app):
    with app.app_context(), write_transaction() as db:
        cfg = lookup_config.load(db)
        cfg.enabled = False
        lookup_config.save(db, cfg)


def walked(app):
    """Its library was gone through already, as on a server that's had lookups on for a while."""
    with app.app_context(), write_transaction() as db:
        walks.restart(db, KEY, QUEUE.walks[0])
        walks._row(db, KEY, QUEUE.walks[0]).active = False


def provider_row(app, key):
    with app.app_context():
        return get_db().get(LookupProvider, key)


# The client


def test_the_client_paces_counts_and_caches(app, net):
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    with app.app_context():
        client = Client(OMDB)
        record = OMDB.record(client, "tt0078748", "movie")
        again = OMDB.record(Client(OMDB), "tt0078748", "movie")
    assert record.title == again.title == "Alien" and len(net.sent) == 1  # the second came from the cache
    assert net.sent[0][1]["apikey"] == "test-key"
    assert provider_row(app, "omdb").used_today == 1
    assert record.genres == ["Horror", "Sci-Fi", "Kaiju"] and record.cast[0] == "Sigourney Weaver" and record.language == "en"


def test_the_pace_is_kept_between_processes(app, net, monkeypatch):
    # The last request's time is in a file, so a lookup by hand and the queue's keep apart in two processes.
    monkeypatch.setattr(OMDB, "min_interval_s", 1.0)
    waits = []
    with app.app_context():
        Client(OMDB, sleep=waits.append)._pace()
        assert waits == []
        Client(OMDB, sleep=waits.append)._pace()
        assert len(waits) == 1 and 0.5 < waits[0] <= 1.0
        # The clock was set back a day: it waits one interval, not a day.
        (lookup_client.ctx().files / "last-omdb").write_text(str(time.time() + 86400))
        Client(OMDB, sleep=waits.append)._pace()
        assert waits[1] == 1.0


def test_a_budget_rests_the_provider_until_tomorrow(app, net):
    with app.app_context(), write_transaction() as db:
        lookup_client.state(db, "omdb").daily_budget = 1
    net.on("https://www.omdbapi.com/", {"i": "tt1", "plot": "full"}, ALIEN)
    with app.app_context():
        OMDB.record(Client(OMDB), "tt1", "movie")
        with pytest.raises(Resting) as rest:
            OMDB.record(Client(OMDB), "tt2", "movie")
    assert rest.value.reason == "budget" and len(net.sent) == 1
    assert provider_row(app, "omdb").block_reason == "budget"


def test_throttling_rests_the_provider(app, net):
    net.on("https://api.tvmaze.com/search/shows", {"q": "a"}, {}, status=429, headers={"retry-after": "30"})
    now = datetime(2026, 12, 1, 12, 0)
    with app.app_context():
        with pytest.raises(Resting) as rest:
            TVMAZE.search(Client(TVMAZE, now=lambda: now), lookup_engine.Query("a", "series"))
        assert rest.value.until == now + timedelta(seconds=30)
        # While it rests nothing is sent.
        with pytest.raises(Resting):
            TVMAZE.search(Client(TVMAZE, now=lambda: now + timedelta(seconds=10)), lookup_engine.Query("b", "series"))
    assert len(net.sent) == 1
    # Without Retry-After: a minute, then two.
    net.on("https://api.tvmaze.com/search/shows", {"q": "a"}, {}, status=429)
    later = now + timedelta(minutes=1)
    with app.app_context():
        for expected in (60, 120):
            with pytest.raises(Resting) as rest:
                TVMAZE.search(Client(TVMAZE, now=lambda: later), lookup_engine.Query("a", "series"))
            assert rest.value.until == later + timedelta(seconds=expected)
            later = rest.value.until
    # An answer puts it back to normal.
    net.on("https://api.tvmaze.com/search/shows", {"q": "a"}, [])
    with app.app_context():
        assert TVMAZE.search(Client(TVMAZE, now=lambda: later), lookup_engine.Query("a", "series")) == []
    row = provider_row(app, "tvmaze")
    assert row.blocked_until is None and row.backoff_s == 0


def test_omdbs_limit_and_a_refused_key(app, net):
    limit = {"Response": "False", "Error": "Request limit reached!"}
    net.on("https://www.omdbapi.com/", {"i": "tt1", "plot": "full"}, limit, status=401)
    now = datetime(2026, 12, 1, 12, 0)
    with app.app_context():
        with pytest.raises(Resting) as rest:
            OMDB.record(Client(OMDB, now=lambda: now), "tt1", "movie")
    assert rest.value.reason == "limit" and rest.value.until == now + timedelta(hours=1)
    net.on("https://www.omdbapi.com/", {"i": "tt2", "plot": "full"}, {"Response": "False", "Error": "Invalid API key!"}, status=401)
    with app.app_context():
        with pytest.raises(Resting) as rest:
            OMDB.record(Client(OMDB, now=lambda: now + timedelta(hours=2)), "tt2", "movie")
        assert rest.value.reason == "key"
        with pytest.raises(Resting):  # stays refused, whatever the time
            OMDB.record(Client(OMDB, now=lambda: now + timedelta(days=3)), "tt3", "movie")


def test_a_failure_backs_off(app, net):
    net.on("https://api.tvmaze.com/shows/9", {"embed[]": "cast"}, TimeoutError())
    with app.app_context():
        with pytest.raises(Failed):
            TVMAZE.record(Client(TVMAZE), "9", "series")
    row = provider_row(app, "tvmaze")
    assert row.block_reason == "failing" and row.backoff_s == 60


def test_matching():
    def c(title, year):
        return Candidate("omdb", title + str(year), title, "movie", year)

    sure, best = match.choose("Alien", 1979, [c("Alien", 1979), c("Aliens", 1986), c("Alien 3", 1992)])
    assert sure.year == 1979 and len(best) == 3
    assert match.choose("Sanjuro", None, [c("Sanjuro", 1962), c("Sanjuro", 2007)])[0] is None
    assert match.choose("The Office", 2005, [c("Office", 2005)])[0] is not None  # a leading "The" doesn't matter
    assert match.imdb_id("https://www.imdb.com/title/tt0056443/?ref_=fn") == "tt0056443"


def test_omdb_is_asked_without_the_year(app, net):
    """OMDb's year is the US release (Seven Samurai: 1956) and `y=` is exact, so the year only scores."""
    seven = {"Response": "True", "Title": "Seven Samurai", "Year": "1956", "Type": "movie", "imdbID": "tt0047478", "Poster": "N/A"}
    net.on("https://www.omdbapi.com/", {"t": "Seven Samurai", "type": "movie"}, seven)
    chud = {"Response": "True", "Title": "C.H.U.D.", "Year": "1984", "Type": "movie", "imdbID": "tt0087015", "Poster": "N/A"}
    net.on("https://www.omdbapi.com/", {"t": "C.H.U.D.", "type": "movie"}, chud)
    with app.app_context():
        found = OMDB.search(Client(OMDB), lookup_engine.Query("Seven Samurai", "movie", 1954))
        assert [c.ref for c in found] == ["tt0047478"] and len(net.sent) == 1
        assert match.choose("Seven Samurai", 1954, found)[0].ref == "tt0047478"
        # A file name's dots became spaces: asked as the acronym.
        found = OMDB.search(Client(OMDB), lookup_engine.Query("C H U D", "movie", 1984))
        assert match.choose("C H U D", 1984, found)[0].ref == "tt0087015"
    # A remake buried under the better-known one: the year digs it out.
    listing = {"Search": [{"Title": "Society", "Year": "2019", "imdbID": "tt1", "Type": "movie", "Poster": "N/A"}]}
    net.on("https://www.omdbapi.com/", {"s": "Society", "type": "movie"}, listing)
    dated = {"Search": [{"Title": "Society", "Year": "1989", "imdbID": "tt0098354", "Type": "movie", "Poster": "N/A"}]}
    net.on("https://www.omdbapi.com/", {"s": "Society", "type": "movie", "y": "1989"}, dated)
    with app.app_context():
        found = OMDB.search(Client(OMDB), lookup_engine.Query("Society", "movie", 1989))
    assert match.choose("Society", 1989, found)[0].ref == "tt0098354"


def test_unrelated_candidates_arent_offered():
    def c(title, year):
        return Candidate("omdb", title + str(year), title, "movie", year)

    assert match.choose("C H U D", 1984, [c("|S|Y|N|C|H|R|O|N|I|C|I|S|S|I|T|U|D|E|S|", 2009)]) == (None, [])
    sure, best = match.choose("Good Will Hunting", 1997, [c("Good Will Hunting", 1998), c("The Making of 'Good Will Hunting'", 1997)])
    assert sure.year == 1998 and len(best) == 2


def test_a_lookup_by_hand_may_go_past_the_queues_budget(app, net, admin):
    video_id = alien(app)
    with app.app_context():
        ref = public_ids.encode("video", video_id)
    with app.app_context(), write_transaction() as db:
        row = lookup_client.state(db, "omdb")
        row.daily_budget, row.day, row.used_today = 1, utcnow().strftime("%Y-%m-%d"), 1
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    with app.app_context():
        with pytest.raises(Resting):  # the queue stops at the budget
            OMDB.record(Client(OMDB), "tt0078748", "movie")
    # Someone typing an IMDb id goes straight to the comparison, past the budget.
    typed = admin.get(f"/plugins/lookups/videos/{ref}?q=https://www.imdb.com/title/tt0078748/")
    assert typed.status_code == 302 and "ref=tt0078748" in typed.headers["Location"]
    compare = admin.get(typed.headers["Location"]).data.decode()
    assert "The crew of a commercial spacecraft" in compare and len(net.sent) == 1


# The queue


def alien(app):
    with app.app_context(), write_transaction() as db:
        return add_video(db, "alien.mp4", "Alien", year=1979, values={"director": ["Scott"]}).id


def test_a_movie_is_matched_and_only_empty_fields_are_filled(app, net):
    video_id = alien(app)
    turn_on(app)
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie"}, ALIEN)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        assert turn() == "matched"
        db = get_db()
        values = meta.values_of(db, [video_id])[video_id]
        video = db.get(Video, video_id)
        assert video.description.startswith("The crew") and video.spoken_language == "en"
        assert values["genre"] == ["Horror", "Science Fiction"]  # Kaiju waits in Unmapped
        assert values["director"] == ["Scott"]  # someone's own: left alone
        assert "Sigourney Weaver" in values["cast"] and len(values["cast"]) == 4
        source = db.get(VideoSource, (video.id, "omdb"))
        assert source.ref == "tt0078748" and "director" not in source.filled and "description" in source.filled
        assert db.scalar(text("SELECT term FROM genre_unmapped")) == "Kaiju"
        assert status().queued == 0
        assert turn() == "empty"


def test_unsure_matches_wait_for_a_choice(app, net):
    with app.app_context(), write_transaction() as db:
        video_id = add_video(db, "sanjuro.mp4", "Sanjuro").id
    turn_on(app)
    listing = {"Search": [
        {"Title": "Sanjuro", "Year": "1962", "imdbID": "tt0056443", "Type": "movie", "Poster": "N/A"},
        {"Title": "Sanjuro", "Year": "2007", "imdbID": "tt0912593", "Type": "movie", "Poster": "N/A"},
    ]}  # fmt: skip
    net.on("https://www.omdbapi.com/", {"s": "Sanjuro", "type": "movie"}, listing)
    net.on("https://www.omdbapi.com/", {"i": "tt0056443", "plot": "full"}, {**ALIEN, "Title": "Sanjuro", "Year": "1962", "imdbID": "tt0056443", "Genre": "Action, Drama", "Plot": "A samurai helps."})
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        turn()
        (job,) = jobs(get_db(), "held")
        assert [c["year"] for c in job.data["candidates"]] == [1962, 2007]
    admin = app.test_client()
    signup(admin, "alice")
    page = admin.get("/plugins/lookups/queue").data.decode()
    assert "Needs a choice" in page and "Sanjuro" in page and "Waiting for someone" in page
    assert "OMDb has none for this title" in page  # neither has a poster
    assert 'href="https://www.imdb.com/title/tt0912593/"' in page
    assert "js/lookups.js" in page and "data-lookups-job" in page
    # From the page's script: JSON, the row stays when it's refused, and goes with the totals when it's done.
    fetch = {"X-Requested-With": "fetch"}
    refused = admin.post(f"/plugins/lookups/{job.id}/choose", data={"imdb": "nonsense"}, headers=fetch)
    assert refused.status_code == 409 and refused.json["done"] is False and "IMDb id" in refused.json["message"]
    chosen = admin.post(f"/plugins/lookups/{job.id}/choose?provider=omdb", data={"ref": "tt0056443"}, headers=fetch)
    assert chosen.status_code == 200 and chosen.json == {"done": True, "message": "Matched.", "queued": 0, "choose": 0}
    with app.app_context():
        db = get_db()
        assert db.get(Video, video_id).description == "A samurai helps."
        assert store.job(db, KEY, job.id).outcome == "matched" and status().held == 0


def test_a_series_then_its_episodes(app, net):
    with app.app_context(), write_transaction() as db:
        first = add_video(db, "w1.mp4", "S01E01", kind="episode", series="The Wire", season=1, episode=1, year=2002)
        second = add_video(db, "w2.mp4", "Second", kind="episode", series="The Wire", season=1, episode=2)
        ids, series_id = (first.id, second.id), first.series_id
    turn_on(app)
    net.on("https://api.tvmaze.com/search/shows", {"q": "The Wire"}, [{"score": 1, "show": SHOW}])
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, SHOW)
    net.on("https://api.tvmaze.com/shows/7/episodes", {"specials": "1"}, EPISODES)
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        # The first episode waits for its series, which is matched, then queues its episodes.
        outcomes = [turn() for _ in range(6)]
        assert outcomes[:4] == ["series", "series", "matched", "matched"]
        db = get_db()
        show = db.get(Series, series_id)
        assert show.description == "Baltimore, seen whole." and show.spoken_language == "en"
        assert db.get(SeriesSource, (series_id, "tvmaze")).ref == "7"
        one, two = (db.get(Video, i) for i in ids)
        assert one.title == "The Target" and one.description == "McNulty starts something."
        assert two.title == "Second" and two.description == "A new detail."  # a real title stays
        assert meta.values_of(db, [two.id])[two.id]["genre"] == ["Crime", "Drama"]
    # Every TVmaze request is in the cache: the whole series cost three.
    assert sum("tvmaze" in url for url, _params in net.sent) == 3


SPECIALS = [
    {"id": 80, "season": 1, "number": None, "type": "significant_special", "name": "The Long Stakeout", "summary": "<p>A film.</p>", "airdate": "2003-01-05"},
    {"id": 81, "season": 1, "number": None, "type": "insignificant_special", "name": "Twice", "summary": "<p>One.</p>", "airdate": "2003-01-06"},
    {"id": 82, "season": 1, "number": None, "type": "insignificant_special", "name": "Twice", "summary": "<p>Two.</p>", "airdate": "2003-01-07"},
]  # fmt: skip


@pytest.mark.parametrize(
    ("season", "number", "title", "ref"),
    [
        (1, 3, "The Long Stakeout", "80"),  # a number of the library's own
        (1, 3, "long stakeout", "80"),
        (0, 1, "The Long Stakeout", "80"),  # kept with the specials
        (2, 1, "The Long Stakeout", None),  # another season's
        (1, 2, "The Long Stakeout", "71"),  # an episode has the number: it's that one
        (1, 3, "Something Else", None),
        (1, 3, "Twice", None),  # two have the title
    ],
)
def test_a_special_without_a_number_is_found_by_its_title(app, net, season, number, title, ref):
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, SHOW)
    net.on("https://api.tvmaze.com/shows/7/episodes", {"specials": "1"}, EPISODES + SPECIALS)
    with app.app_context():
        with write_transaction() as db:
            video_id = add_video(db, "w.mp4", title, kind="episode", series="The Wire", season=season, episode=number).id
        found = lookup_engine.find_episode(lookup_config.read(), get_db().get(Video, video_id), {"tvmaze": "7"})
    assert (found.record.ref if found.record else None) == ref
    if ref == "80":
        assert (found.record.description, found.record.year, found.record.genres) == ("A film.", 2003, ["Drama", "Crime"])


@pytest.mark.parametrize("order", [("tvmaze", "omdb"), ("omdb", "tvmaze")])
@pytest.mark.parametrize(("title", "agrees"), [("The Long Stakeout", True), ("Unrelated", False)])
def test_a_specials_number_isnt_trusted_on_another_provider(app, net, title, agrees, order):
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, SHOW)
    net.on("https://api.tvmaze.com/shows/7/episodes", {"specials": "1"}, EPISODES + SPECIALS)
    net.on("https://www.omdbapi.com/", {"i": "tt0306414"}, {"Response": "True", "Title": "The Wire", "totalSeasons": "1"})
    listing = {"Response": "True", "Episodes": [{"Title": title, "Episode": "3", "imdbID": "tt0000003", "Released": "2003-01-05"}]}
    net.on("https://www.omdbapi.com/", {"i": "tt0306414", "Season": 1}, listing)
    record = {**ALIEN, "Title": title, "imdbID": "tt0000003", "Type": "episode", "Director": "Ada Example"}
    net.on("https://www.omdbapi.com/", {"i": "tt0000003", "plot": "full"}, record)
    with app.app_context():
        with write_transaction() as db:
            video = add_video(db, "w.mp4", "The Long Stakeout", kind="episode", series="The Wire", season=1, episode=3)
            video_id = video.id
        refs = {"tvmaze": "7", "omdb": "tt0306414"}
        cfg = lookup_config.read()
        cfg.order["episode"] = list(order)
        assert [p.key for p in cfg.providers_for("episode")] == list(order)
        found = lookup_engine.find_episode(cfg, get_db().get(Video, video_id), refs)
    # Both when they agree, in their order; the special alone when they don't.
    refs_found = {"tvmaze": "80", "omdb": "tt0000003"}
    assert [r.ref for r in found.records] == [refs_found[key] for key in order if agrees or key == "tvmaze"]
    assert found.record.director == (["Ada Example"] if agrees else [])
    if not agrees:
        assert (found.record.ref, found.record.description) == ("80", "A film.")


def test_a_resting_provider_doesnt_hold_up_the_others(app, net):
    alien(app)
    with app.app_context(), write_transaction() as db:
        add_video(db, "w1.mp4", "Pilot", kind="episode", series="The Wire", season=1, episode=1)
        row = lookup_client.state(db, "omdb")
        row.blocked_until, row.block_reason = datetime(2100, 1, 1), "limit"
    turn_on(app)
    net.on("https://api.tvmaze.com/search/shows", {"q": "The Wire"}, [{"score": 1, "show": SHOW}])
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, SHOW)
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        assert turn() == "series"  # the movie, first in line, waits for OMDb
        assert turn() == "matched"  # the series, on TVmaze
        assert not any("omdbapi" in url for url, _params in net.sent)


# Screens


@pytest.fixture
def admin(app):
    client = app.test_client()
    signup(client, "alice")
    return client


def test_looking_a_video_up_by_hand(app, net, admin):
    video_id = alien(app)
    with app.app_context():
        ref = public_ids.encode("video", video_id)
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie"}, ALIEN)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    editor = admin.get(f"/library/videos/{ref}").data.decode()
    assert "Not matched with online metadata yet" in editor and f"/plugins/lookups/videos/{ref}" in editor
    page = admin.get(f"/plugins/lookups/videos/{ref}").data.decode()
    assert "Alien" in page and "provider=omdb" in page and "ref=tt0078748" in page
    compare = admin.get(f"/plugins/lookups/videos/{ref}/compare?provider=omdb&ref=tt0078748").data.decode()
    assert 'name="use_description" value="1" checked' in compare  # empty: ticked
    assert 'name="use_director" value="1" aria' in compare  # someone's own: offered, not ticked
    assert "Kaiju" in compare
    done = admin.post(f"/plugins/lookups/videos/{ref}/apply", data={"provider": "omdb", "ref": "tt0078748", "use_description": "1", "use_director": "1"})
    assert done.status_code == 302
    assert "Used description, director from OMDb" in admin.get(done.headers["Location"]).data.decode()
    with app.app_context():
        db = get_db()
        video = db.get(Video, video_id)
        assert meta.values_of(db, [video_id])[video_id]["director"] == ["Ridley Scott"]
        assert db.get(VideoSource, (video.id, "omdb")).filled == ["description", "director"]
    # Someone edits the description: it's theirs now.
    form = {"title": "Alien", "kind": "movie", "year": "1979", "description": "Mine.", "field_director": "Ridley Scott"}
    assert admin.post(f"/library/videos/{ref}", data=form).status_code == 302
    with app.app_context():
        db = get_db()
        assert db.get(VideoSource, (db.get(Video, video_id).id, "omdb")).filled == ["director"]


def test_the_api_has_the_imdb_id(app, admin):
    """It's under the plugin's name, `null` until a lookup matched the video on OMDb."""
    with app.app_context(), write_transaction() as db:
        matched = public_ids.encode("video", _matched(db, "Movies/Alien (1979).mp4", "Alien", "tt0078748").id)
        other = public_ids.encode("video", add_video(db, "Movies/Ran.mp4", "Ran").id)
    client = app.test_client()
    token = client.post("/api/v1/session", json={"identifier": "alice@example.com", "password": PASSWORD}).json["token"]
    for video, found in ((matched, "tt0078748"), (other, None)):
        answer = client.get(f"/api/v1/videos/{video}", headers={"Authorization": f"Bearer {token}"}).json
        assert answer["plugins"]["lookups"] == {"imdb_id": found} and "imdb_id" not in answer["video"]


def test_a_resting_provider_is_said_plainly(app, net, admin, monkeypatch):
    video_id = alien(app)
    with app.app_context():
        ref = public_ids.encode("video", video_id)
    monkeypatch.delenv(KEY_VARIABLE)
    page = admin.get(f"/plugins/lookups/videos/{ref}").data.decode()
    assert "OMDb has no API key yet" in page and not net.sent


def test_administration_metadata(app, net, admin, monkeypatch):
    turn_off(app)
    alien(app)
    page = admin.get("/plugins/lookups/settings").data.decode()
    assert "Automatic lookups" in page and KEY_VARIABLE in page and "TVmaze" in page
    monkeypatch.delenv(KEY_VARIABLE)
    form = {"enabled": "1", "omdb_enabled": "1", "omdb_key": "abcd1234", "omdb_budget": "500", "tvmaze_enabled": "1",
            "tvmaze_budget": "", "order_movie_0": "omdb", "order_series_0": "omdb", "order_series_1": "tvmaze",
            "order_episode_0": "tvmaze", "order_episode_1": "", "fill_cast": "1"}  # fmt: skip
    assert admin.post("/plugins/lookups/settings", data=form).status_code == 302
    with app.app_context():
        db = get_db()
        cfg = lookup_config.load(db)
        assert cfg.enabled and cfg.order["series"] == ["omdb", "tvmaze"] and cfg.order["episode"] == ["tvmaze"]
        assert cfg.fill == {"cast": True, "writer": False, "country": False, "rated": False, "posters": False, "language": False}
        row = db.get(LookupProvider, "omdb")
        assert (row.api_key, row.daily_budget) == ("abcd1234", 500)
        assert queue.handle().walking(db, walk.NAME)
    page = admin.get("/plugins/lookups/settings").data.decode()
    assert "abcd1234" not in page and "••••••••1234" in page
    # The masked key posted back leaves the key as it is.
    admin.post("/plugins/lookups/settings", data={**form, "omdb_key": "••••••••1234"})
    assert provider_row(app, "omdb").api_key == "abcd1234"
    # Backups carry the settings, never the key.
    from sanjuro.backup import export

    with app.app_context():
        assert "abcd1234" not in json.dumps(lookup_config.export(get_db()))
        assert export is not None


def test_settings_save_themselves_and_refuse_a_bad_budget(app, net, admin, monkeypatch):
    """The page's script (autosave.js) posts with `X-Autosave`: JSON back, the rest saved, the key masked."""
    monkeypatch.delenv(KEY_VARIABLE)
    form = {"omdb_enabled": "1", "omdb_key": "abcd1234", "omdb_budget": "9oo", "tvmaze_enabled": "1",
            "order_movie_0": "omdb", "order_series_0": "tvmaze", "order_episode_0": "tvmaze"}  # fmt: skip
    answer = admin.post("/plugins/lookups/settings", data=form, headers={"X-Autosave": "1"})
    assert answer.status_code == 200
    assert answer.json["errors"] == {"omdb_budget": "OMDb’s requests a day must be a whole number."}
    assert answer.json["fields"]["omdb_key"] == "••••••••1234"
    assert provider_row(app, "omdb").api_key == "abcd1234"
    # Nothing was flashed for a page that never reloaded.
    assert "must be a whole number" not in admin.get("/plugins/lookups/settings").data.decode()
    page = admin.get("/plugins/lookups/settings").data.decode()
    assert "data-autosave" in page and ">Test</button>" in page and "Save and" not in page


def test_test_saves_the_key_typed_and_tests_it(app, net, admin, monkeypatch):
    monkeypatch.delenv(KEY_VARIABLE)
    net.on("https://www.omdbapi.com/", {"i": "tt0047478", "plot": "full"}, {**ALIEN, "Title": "Seven Samurai", "Year": "1954"})
    form = {"omdb_enabled": "1", "omdb_key": "fresh-key", "omdb_budget": "800", "tvmaze_enabled": "1",
            "order_movie_0": "omdb", "order_series_0": "tvmaze", "order_episode_0": "tvmaze", "action": "test:omdb"}  # fmt: skip
    done = admin.post("/plugins/lookups/settings", data=form)
    assert done.status_code == 302
    assert (provider_row(app, "omdb").api_key, provider_row(app, "omdb").daily_budget) == ("fresh-key", 800)
    assert net.sent[-1][1]["apikey"] == "fresh-key"
    page = admin.get(done.headers["Location"]).data.decode()
    assert "OMDb answered: Seven Samurai (1954)." in page and "••••••••-key" in page


def test_the_queue_page_pauses_and_moves_to_the_front(app, net, admin):
    with app.app_context(), write_transaction() as db:
        works = [add_video(db, f"m{i}.mp4", f"Movie {i}").id for i in range(3)]
        queue.enqueue(db, [("video", w, "library") for w in works])
    turn_on(app)
    page = admin.get("/plugins/lookups/queue").data.decode()
    assert page.index("Movie 0") < page.index("Movie 2") and "Move Movie 2 to the front" in page
    assert "Providers" in page and "OMDb" in page
    with app.app_context():
        last = job_for(get_db(), video_id=works[2]).id
    admin.post(f"/plugins/lookups/queue/lookups/jobs/{last}/front")
    page = admin.get("/plugins/lookups/queue").data.decode()
    assert page.index("Movie 2") < page.index("Movie 0") and "Moved to front" in page
    admin.post("/plugins/lookups/queue/lookups/pause")
    with app.app_context():
        assert turn() == "paused"
    admin.post("/plugins/lookups/queue/lookups/resume")
    assert admin.get("/plugins/lookups/settings").status_code == 200


def statements(app, client, url):
    seen = []
    with app.app_context():
        target = engine()

    def count(conn, cursor, statement, params, context, executemany):
        seen.append(statement)

    event.listen(target, "before_cursor_execute", count)
    try:
        assert client.get(url).status_code == 200
    finally:
        event.remove(target, "before_cursor_execute", count)
    return len(seen)


def test_the_queue_page_reads_the_same_however_many_rows(app, net, admin):
    def add(n, start):
        with app.app_context(), write_transaction() as db:
            made = [add_video(db, f"x{start + i}.mp4", f"X {start + i}") for i in range(n)]
            queue.enqueue(db, [("video", v.id, "library") for v in made])
            ep = add_video(db, f"e{start}.mp4", "Ep", kind="episode", series=f"Show {start}", season=1, episode=1)
            queue.enqueue(db, [("series", ep.series_id, "library")])
            held = job_for(db, video_id=made[0].id)
            store.hold(db, KEY, held.id, {"candidates": [Candidate("omdb", "tt1", "X", "movie", 2000).to_json()]})
            store.finish(db, KEY, job_for(db, video_id=made[1].id).id, "no_match")

    add(3, 0)
    admin.get("/plugins/lookups/queue")  # the first request also sets things up
    before = statements(app, admin, "/plugins/lookups/queue")
    add(5, 100)
    assert statements(app, admin, "/plugins/lookups/queue") == before


def test_lookup_reads_are_indexed(app):
    from tests.test_library_data import plan

    with app.app_context():
        db = get_db()
        db.execute(text("ANALYZE"))
        checks = (
            "SELECT video_id FROM work_sources WHERE video_id IN (1, 2)",
            "SELECT video_id FROM work_sources WHERE provider = 'omdb' AND ref IN ('a', 'b')",
            "SELECT provider FROM series_sources WHERE series_id = 1",
            "SELECT provider, key FROM lookup_cache WHERE fetched_at < '2026-01-01' LIMIT 500",
            "SELECT body FROM lookup_cache WHERE provider = 'omdb' AND key = 'x'",
            "SELECT visible, season_no, episode_no, id FROM videos WHERE series_id = 1"
            " AND (visible, season_no, episode_no, id) > (1, 1, 1, 1) ORDER BY visible, season_no, episode_no, id LIMIT 500",
            "SELECT id FROM videos WHERE id > 0 ORDER BY id LIMIT 500",
            "SELECT min(year) FROM videos WHERE series_id = 1",
        )
        for sql in checks:
            steps = plan(db, sql, {})
            bad = [s for s in steps if (s.startswith("SCAN") and "walk" not in sql) or "TEMP B-TREE" in s]
            assert not bad, (sql, steps)


def test_other_videos_only_with_the_switch(app, net, admin):
    with app.app_context(), write_transaction() as db:
        clip = add_video(db, "clip.mp4", "Alien", year=1979, kind="video")
        clip_id, clip_work = clip.id, clip.id
        ref = public_ids.encode("video", clip_id)
    alien(app)
    turn_on(app)
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        walks.turn(registry.get(KEY), None)
        assert job_for(get_db(), video_id=clip_work) is None
    editor = admin.get(f"/library/videos/{ref}").data.decode()
    assert "Other videos aren’t looked up" in editor and f"/plugins/lookups/videos/{ref}" not in editor
    assert "Look up other videos" in admin.get(f"/plugins/lookups/videos/{ref}").data.decode() and not net.sent
    # Switched on: the walk starts again and queues it after the movies, and it's looked up as a movie.
    form = {"enabled": "1", "other": "1", "omdb_enabled": "1", "tvmaze_enabled": "1", "order_movie_0": "omdb",
            "order_series_0": "tvmaze", "order_episode_0": "tvmaze"}  # fmt: skip
    admin.post("/plugins/lookups/settings", data=form)
    with app.app_context():
        assert lookup_config.read().other and queue.handle().walking(get_db(), walk.NAME)
    with app.app_context():
        walks.turn(registry.get(KEY), None)
    with app.app_context():
        job = job_for(get_db(), video_id=clip_work)
        assert job.reason == "other" and jobs(get_db())[-1].id == job.id
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie"}, ALIEN)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    assert "provider=omdb" in admin.get(f"/plugins/lookups/videos/{ref}").data.decode()
    # Off again: one still queued finishes without a lookup.
    admin.post("/plugins/lookups/settings", data={**form, "other": ""})
    with app.app_context(), write_transaction() as db:
        store.to_front(db, KEY, job.id)
    with app.app_context():
        assert turn() == "none"


def test_ticked_videos_go_to_the_front(app, net, admin):
    with app.app_context(), write_transaction() as db:
        made = [add_video(db, f"q{i}.mp4", f"Q {i}") for i in range(3)]
        clip = add_video(db, "clip.mp4", "Clip", kind="video")
        queue.enqueue(db, [("video", v.id, "library") for v in made])
        refs = [public_ids.encode("video", v.id) for v in (made[2], clip)]
        last = made[2].id
    done = admin.post("/plugins/lookups/queue-videos", data={"video_id": refs, "next": "/plugins/lookups/queue"})
    page = admin.get(done.headers["Location"]).data.decode()
    assert "Queued 1 for lookup" in page and "1 other video left out" in page
    with app.app_context():
        assert jobs(get_db())[0].subject == last


# Posters, and reviewing a series lookup (Sanjuro’s docs/plans/2026-12-01-12-00-00-lookup-review-and-posters.md)

needs_ffmpeg = pytest.mark.skipif(not shutil.which("ffmpeg"), reason="FFmpeg isn't installed")
POSTER_URL = "https://m.media-amazon.com/images/alien.jpg"
SHOW_POSTER = "https://static.tvmaze.com/uploads/images/original/wire.jpg"


@pytest.fixture
def poster_image(tmp_path):
    out = tmp_path / "poster.png"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=c=red:size=300x450", "-frames:v", "1", str(out)],
        check=True,
    )  # fmt: skip
    return out.read_bytes()


def _serve_posters(net, image):
    for url in (POSTER_URL, SHOW_POSTER):
        net.on(url, None, image, headers={"content-type": "image/png"})


@needs_ffmpeg
def test_a_matched_movie_keeps_its_poster_and_it_can_be_removed(app, net, admin, poster_image):
    video_id = alien(app)
    turn_on(app, posters=True)
    _serve_posters(net, poster_image)
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie"}, {**ALIEN, "Poster": POSTER_URL})
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, {**ALIEN, "Poster": POSTER_URL})
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        assert turn() == "matched"
        db = get_db()
        work = db.get(Video, video_id)
        assert work.art_poster and art.file_for(app.config["DATA_DIR"], work.art_poster).is_file()
        assert "poster" in db.get(VideoSource, (work.id, "omdb")).filled
        value = work.art_poster
        ref = public_ids.encode("video", video_id)
    editor = admin.get(f"/library/videos/{ref}").data.decode()
    assert "Poster from OMDb" in editor
    assert admin.get(f"/thumb/{ref}/poster").status_code == 200
    done = admin.post(f"/library/videos/{ref}/image", data={"shape": "poster", "action": "reset"})
    assert "Poster removed." in admin.get(done.headers["Location"]).data.decode()
    with app.app_context():
        db = get_db()
        work = db.get(Video, video_id)
        assert work.art_poster is None and "poster" not in db.get(VideoSource, (work.id, "omdb")).filled
    assert not art.file_for(app.config["DATA_DIR"], value).exists()
    assert admin.get(f"/thumb/{ref}/poster").status_code == 404
    # Only removing: a frame can't be posted as a movie's poster.
    assert admin.post(f"/library/videos/{ref}/image", data={"shape": "poster", "video": ref, "t": "1"}).status_code == 404


@needs_ffmpeg
def test_the_comparison_page_offers_the_poster(app, net, admin, poster_image):
    video_id = alien(app)
    turn_on(app, posters=True)
    _serve_posters(net, poster_image)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, {**ALIEN, "Poster": POSTER_URL})
    with app.app_context():
        ref = public_ids.encode("video", video_id)
    compare = admin.get(f"/plugins/lookups/videos/{ref}/compare?provider=omdb&ref=tt0078748").data.decode()
    assert 'name="use_poster" value="1" checked' in compare and POSTER_URL in compare
    # Unticked: no poster.
    admin.post(f"/plugins/lookups/videos/{ref}/apply", data={"provider": "omdb", "ref": "tt0078748"})
    with app.app_context():
        assert get_db().get(Video, video_id).art_poster is None
    done = admin.post(f"/plugins/lookups/videos/{ref}/apply", data={"provider": "omdb", "ref": "tt0078748", "use_poster": "1"})
    assert "Used poster from OMDb" in admin.get(done.headers["Location"]).data.decode()
    with app.app_context():
        first = get_db().get(Video, video_id).art_poster
        assert first
    # Now it has one: offered, not ticked; ticking replaces it and removes the old files.
    compare = admin.get(f"/plugins/lookups/videos/{ref}/compare?provider=omdb&ref=tt0078748").data.decode()
    assert 'name="use_poster" value="1" aria-label' in compare and f"/thumb/{ref}/poster" in compare
    admin.post(f"/plugins/lookups/videos/{ref}/apply", data={"provider": "omdb", "ref": "tt0078748", "use_poster": "1"})
    with app.app_context():
        assert get_db().get(Video, video_id).art_poster not in (None, first)
    assert not art.file_for(app.config["DATA_DIR"], first).exists()


@needs_ffmpeg
def test_with_posters_off_the_poster_is_still_offered(app, net, admin, poster_image):
    video_id = alien(app)
    turn_on(app, posters=False)
    _serve_posters(net, poster_image)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, {**ALIEN, "Poster": POSTER_URL})
    with app.app_context():
        ref = public_ids.encode("video", video_id)
    compare = admin.get(f"/plugins/lookups/videos/{ref}/compare?provider=omdb&ref=tt0078748").data.decode()
    assert 'name="use_poster" value="1" aria-label' in compare  # offered, not ticked
    admin.post(f"/plugins/lookups/videos/{ref}/apply", data={"provider": "omdb", "ref": "tt0078748", "use_poster": "1"})
    with app.app_context():
        assert get_db().get(Video, video_id).art_poster


def test_an_episode_isnt_offered_a_poster(app, net, admin):
    with app.app_context(), write_transaction() as db:
        video = add_video(db, "w1.mp4", "S01E01", kind="episode", series="The Wire", season=1, episode=1)
        apply_ref = public_ids.encode("video", video.id)
        db.add(SeriesSource(series_id=video.series_id, provider="omdb", ref="tt0306414"))
    turn_on(app, posters=True)
    episode = {**ALIEN, "Title": "The Target", "Type": "episode", "Season": "1", "Episode": "1", "Poster": POSTER_URL}
    net.on("https://www.omdbapi.com/", {"i": "tt0306414", "Season": "1"}, {"Response": "True", "Episodes": [{"Episode": "1", "imdbID": "tt0749451"}]})
    net.on("https://www.omdbapi.com/", {"i": "tt0749451", "plot": "full"}, episode)
    compare = admin.get(f"/plugins/lookups/videos/{apply_ref}/compare?episode=1").data.decode()
    assert "use_poster" not in compare


@needs_ffmpeg
def test_a_series_lookup_is_reviewed_field_by_field(app, net, admin, poster_image):
    with app.app_context(), write_transaction() as db:
        first = add_video(db, "w1.mp4", "S01E01", kind="episode", series="The Wire", season=1, episode=1)
        add_video(db, "w2.mp4", "S01E02", kind="episode", series="The Wire", season=1, episode=2)
        series_id = first.series_id
        db.get(Series, series_id).description = "Mine."
    turn_on(app, posters=True)
    _serve_posters(net, poster_image)
    show = {**SHOW, "image": {"original": SHOW_POSTER}}
    net.on("https://api.tvmaze.com/search/shows", {"q": "The Wire"}, [{"score": 1, "show": show}])
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, show)
    net.on("https://api.tvmaze.com/shows/7/episodes", {"specials": "1"}, EPISODES)
    with app.app_context():
        ref = public_ids.encode("series", series_id)
    page = admin.get(f"/plugins/lookups/series/{ref}").data.decode()
    assert f"/plugins/lookups/series/{ref}/compare" in page and 'name="ref" value="7"' in page
    compare = admin.get(f"/plugins/lookups/series/{ref}/compare?provider=tvmaze&ref=7").data.decode()
    assert 'name="use_description" value="1" aria-label' in compare  # it has one: offered, not ticked
    assert 'name="use_spoken_language" value="1" checked' in compare
    assert 'name="use_poster" value="1" checked' in compare
    assert "Look up its 2 episodes too" in compare and 'name="episodes" value="1" checked' in compare
    # Language and poster, without the episodes: matched, and nothing queued.
    done = admin.post(f"/plugins/lookups/series/{ref}/apply", data={"provider": "tvmaze", "ref": "7", "use_spoken_language": "1", "use_poster": "1"})
    flashed = admin.get(done.headers["Location"]).data.decode()
    assert "Used spoken language, poster from TVmaze.</p>" in flashed
    with app.app_context():
        db = get_db()
        show_row = db.get(Series, series_id)
        assert (show_row.description, show_row.spoken_language) == ("Mine.", "en") and show_row.art_poster
        assert db.get(SeriesSource, (series_id, "tvmaze")).ref == "7"
        assert jobs(db) == []
    # The description ticked, and the episodes: it's replaced and the episodes are queued.
    admin.post(f"/plugins/lookups/series/{ref}/apply", data={"provider": "tvmaze", "ref": "7", "use_description": "1", "episodes": "1"})
    with app.app_context():
        db = get_db()
        assert db.get(Series, series_id).description == "Baltimore, seen whole."
        job = queue.job_for(db, series_id=series_id)
        assert job.state == "queued" and job.checkpoint["cursor"] == []
        assert [turn() for _ in range(4)] == ["matched", "matched", "matched", "empty"]
    with app.app_context():
        assert get_db().get(Video, first.id).title == "The Target"


def _wire(app, net, episodes=2):
    """The Wire with its episodes, and TVmaze knowing it. Returns `(series id, [video ids])`."""
    net.on("https://api.tvmaze.com/search/shows", {"q": "The Wire"}, [{"score": 1, "show": SHOW}])
    net.on("https://api.tvmaze.com/shows/7", {"embed[]": "cast"}, SHOW)
    net.on("https://api.tvmaze.com/shows/7/episodes", {"specials": "1"}, EPISODES)
    with app.app_context(), write_transaction() as db:
        made = [add_video(db, f"w{i}.mp4", f"S01E0{i}", kind="episode", series="The Wire", season=1, episode=i) for i in range(1, episodes + 1)]
        return made[0].series_id, [v.id for v in made]


def test_a_series_episodes_are_looked_up_with_automatic_lookups_off(app, net, admin):
    """Looking a series up by hand asks for its episodes too: they don't wait for the switch, which is for what
    nobody asked for."""
    turn_off(app)
    series_id, episodes = _wire(app, net)
    with app.app_context(), write_transaction() as db:
        movie = add_video(db, "alien.mp4", "Alien", year=1979)
        queue.enqueue(db, [("video", movie.id, "library")])
        movie_id, ref = movie.id, public_ids.encode("series", series_id)
    with app.app_context():
        assert turn() == "off"  # nobody asked for the movie
    done = admin.post(f"/plugins/lookups/series/{ref}/apply", data={"provider": "tvmaze", "ref": "7", "episodes": "1"})
    page = admin.get(done.headers["Location"]).data.decode()
    assert "Its episodes are looked up next" in page
    with app.app_context():
        assert [turn() for _ in range(4)] == ["matched", "matched", "matched", "off"]
        db = get_db()
        assert [db.get(Video, v).title for v in episodes] == ["The Target", "The Detail"]
        assert db.get(Video, episodes[0]).description == "McNulty starts something."
        assert [j.subject for j in jobs(db)] == [movie_id]  # still waiting for the switch
    assert "Automatic lookups are off" in admin.get("/plugins/lookups/queue").data.decode()


def test_a_series_episodes_wait_their_turn(app, net, admin):
    """After what someone asked for before, in order, and before what nobody did, with every batch behind the last."""
    series_id, episodes = _wire(app, net)
    with app.app_context():
        with write_transaction() as db:
            alien, heat = (add_video(db, f"{t}.mp4", t) for t in ("Alien", "Heat"))
            queue.enqueue(db, [("video", heat.id, "library")])
            queue.enqueue(db, [("video", alien.id, "moved")])
            queue.enqueue(db, [("series", series_id, "moved")])
            alien_id, heat_id = alien.id, heat.id
        lookup_engine.EPISODE_BATCH, batch = 1, lookup_engine.EPISODE_BATCH
        try:
            assert turn() == "matched"  # the series
        finally:
            lookup_engine.EPISODE_BATCH = batch
        waiting = jobs(get_db())
        assert [(j.subject, j.reason) for j in waiting] == [
            (alien_id, "moved"), (episodes[0], "asked"), (episodes[1], "asked"), (heat_id, "library"),
        ]  # fmt: skip
        assert {j.moved_by for j in waiting if j.reason == "asked"} == {None}
    page = admin.get("/plugins/lookups/queue").data.decode()
    assert page.count("Asked for") == 2


def test_what_was_ticked_is_looked_up_with_automatic_lookups_off(app, net, admin):
    turn_off(app)
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie", "y": "1979", "plot": "full"}, ALIEN)
    with app.app_context(), write_transaction() as db:
        asked, other = add_video(db, "alien.mp4", "Alien", year=1979), add_video(db, "heat.mp4", "Heat", year=1995)
        queue.enqueue(db, [("video", other.id, "library"), ("video", asked.id, "library")])
        ref, other_id = public_ids.encode("video", asked.id), other.id
    admin.post("/plugins/lookups/queue-videos", data={"video_id": [ref]})
    with app.app_context():
        assert turn() != "off" and turn() == "off"
        assert [j.subject for j in jobs(get_db())] == [other_id]


def test_with_automatic_lookups_off_nothing_goes_through_the_library(app, net, admin):
    """Neither the button nor a walk begun before it was turned off, even while something asked for runs."""
    turn_off(app)
    series_id, _episodes = _wire(app, net, episodes=1)
    with app.app_context(), write_transaction() as db:
        add_video(db, "alien.mp4", "Alien", year=1979)
        queue.handle().restart_walk(db, "videos")
        queue.enqueue(db, [("series", series_id, "moved")])
    page = admin.post("/plugins/lookups/settings", data={"walk": "1", "omdb_enabled": "1", "tvmaze_enabled": "1"}, follow_redirects=True)
    assert "Turn on Automatic lookups first" in page.data.decode()
    with app.app_context():
        assert [turn() for _ in range(3)] == ["matched", "matched", "off"]
        assert jobs(get_db()) == []


def test_the_server_takes_what_was_asked_for(app, net):
    """The same through the runner itself, and what it reads to know."""
    turn_off(app)
    series_id, episodes = _wire(app, net)
    with app.app_context():
        with write_transaction() as db:
            queue.enqueue(db, [("series", series_id, "moved")])
        for _ in range(3):
            assert runner.turn(app, KEY) == 0
        assert runner.turn(app, KEY) == runner.OFF_S
        assert get_db().get(Video, episodes[1]).title == "The Detail"
        plan = get_db().execute(text(
            "EXPLAIN QUERY PLAN SELECT reason FROM queue_jobs WHERE queue = 'x' AND state = 'queued' ORDER BY rank, id LIMIT 1"
        )).all()
        assert all("USING INDEX ix_queue_jobs_queue (queue=? AND state=?)" in row[-1] for row in plan), plan


def test_a_series_lookup_by_imdb_id(app, net, admin):
    with app.app_context(), write_transaction() as db:
        series_id = add_video(db, "w1.mp4", "S01E01", kind="episode", series="The Wire", season=1, episode=1).series_id
        ref = public_ids.encode("series", series_id)
    page = admin.get(f"/plugins/lookups/series/{ref}/compare?imdb=nonsense").data.decode()
    assert "That isn’t an IMDb id" in page
    net.on("https://www.omdbapi.com/", {"i": "tt0306414", "plot": "full"}, {**ALIEN, "Title": "The Wire", "Type": "series", "imdbID": "tt0306414", "Plot": "Baltimore."})
    page = admin.get(f"/plugins/lookups/series/{ref}/compare?imdb=tt0306414").data.decode()
    assert "Use from OMDb" in page and 'name="imdb" value="tt0306414"' in page


def test_lookups_calls_only_the_hosts_it_names(app):
    from sanjuro.plugin_api import AccessDenied, context, fetch

    app.config["OUTSIDE_TRANSPORT"] = lambda url, timeout, headers: (200, {}, b"{}")
    with app.app_context(), context("lookups").scope():
        assert fetch("https://api.tvmaze.com/shows/1", 5)[0] == 200
        for refused in ("https://example.com/x", "http://api.tvmaze.com/shows/1"):
            with pytest.raises(AccessDenied):
                fetch(refused, 5)


def test_its_links_sit_in_core_pages(app):
    signup(app.test_client(), "alice")
    admin = new_client(app, "alice")
    with app.app_context(), write_transaction() as db:
        video = add_video(db, "Shows/Wire/S01E01.mp4", "Pilot", kind="episode", series="The Wire", season=1, episode=1)
        series_ref = public_ids.encode("series", video.series_id)
    series_page = admin.get(f"/series/{series_ref}").data.decode()
    assert f"/plugins/lookups/series/{series_ref}" in series_page and "Look up this series" in series_page
    assert "Look up online, first in line" in admin.get("/library/metadata").data.decode()
    assert 'href="/plugins/lookups/queue"' in admin.get("/library").data.decode()
    with app.app_context():
        from sanjuro.plugin_host import lifecycle

        lifecycle.disable("lookups")
    assert "Look up this series" not in admin.get(f"/series/{series_ref}").data.decode()


def test_its_line_on_plugins_manage(app):
    signup(app.test_client(), "alice")
    page = new_client(app, "alice").get("/admin/plugins").data.decode()
    assert "Nothing waiting · in the background" in page and "OMDb needs a key" in page
    turn_off(app)
    assert "Nothing waiting · automatic lookups off" in new_client(app, "alice").get("/admin/plugins").data.decode()


def test_what_was_in_the_library_before_is_looked_up_once(app, net):
    """Installed onto a library, or a server whose settings were never saved: nobody has to press anything."""
    _series, episodes = _wire(app, net)
    with app.app_context():
        while turn() != "empty":
            pass
        assert [get_db().get(Video, v).title for v in episodes] == ["The Target", "The Detail"]
        with write_transaction() as db:
            add_video(db, "heat.mp4", "Heat", year=1995)
        assert turn() == "empty" and jobs(get_db()) == []  # not a second time


def test_a_library_that_was_gone_through_isnt_again(app, net):
    """As a server with lookups on has it from before: the walk's row is there, and done."""
    walked(app)
    _wire(app, net)
    with app.app_context():
        assert turn() == "empty" and jobs(get_db()) == []


def test_a_new_server_looks_up_what_a_scan_finds(app, net):
    """Nobody has opened the settings."""
    _series, episodes = _wire(app, net)
    with app.app_context():
        with write_transaction() as db:
            signals.on_new_videos(db, episodes)
        while turn() != "empty":
            pass
        assert [get_db().get(Video, v).title for v in episodes] == ["The Target", "The Detail"]


def _until_idle():
    """Turns until nothing can run: a turn that only moved jobs to the end says "resting", and the next looks again."""
    found = []
    while True:
        before = [(j.subject, j.tier) for j in jobs(get_db())]
        outcome = turn()
        if outcome in ("empty", "resting") and [(j.subject, j.tier) for j in jobs(get_db())] == before:
            return found
        found.append(outcome)


@pytest.mark.parametrize("why", ["no key", "limit", "off", "refused"])
def test_what_cant_be_looked_up_goes_to_the_end(app, net, monkeypatch, why):
    """120 movies before one series: more than the 50 jobs the core looks at."""
    if why == "no key":
        monkeypatch.delenv(KEY_VARIABLE)
    else:
        with app.app_context(), write_transaction() as db:
            row = lookup_client.state(db, "omdb")
            row.enabled = why != "off"
            if why == "refused":
                row.block_reason = "key"
            elif why == "limit":
                row.blocked_until, row.block_reason = utcnow() + timedelta(hours=5), "budget"
    with app.app_context(), write_transaction() as db:
        movies = [add_video(db, f"m{i}.mp4", f"Movie {i}", year=1990).id for i in range(120)]
    _series, episodes = _wire(app, net)
    with app.app_context():
        with write_transaction() as db:
            signals.on_new_videos(db, movies)
            signals.on_new_videos(db, episodes)
        _until_idle()
        assert [get_db().get(Video, v).title for v in episodes] == ["The Target", "The Detail"]
        waiting = jobs(get_db())
        assert [j.subject for j in waiting] == movies[: len(waiting)] and {j.tier for j in waiting} == {1}  # in the order they had
        assert status().queued == 120 and not [u for u, _ in net.sent if "omdbapi" in u]
        assert _until_idle() == []  # and there they stay, without being moved again
    # Once it can be asked, they carry on by themselves.
    if why == "no key":
        monkeypatch.setenv(KEY_VARIABLE, "test-key")
    else:
        with app.app_context(), write_transaction() as db:
            row = lookup_client.state(db, "omdb")
            row.enabled, row.block_reason, row.blocked_until = True, None, None
    with app.app_context():
        assert turn() == "no_match" and status().queued == 119


def test_the_runner_looks_again_soon_after_moving_some(app, net, monkeypatch):
    monkeypatch.delenv(KEY_VARIABLE)
    with app.app_context():
        with write_transaction() as db:
            signals.on_new_videos(db, [add_video(db, f"m{i}.mp4", f"Movie {i}", year=1990).id for i in range(60)])
        assert [runner.turn(app, KEY) for _ in range(3)] == [5, 5, runner.EMPTY_S]


def test_a_short_pause_moves_nothing(app, net):
    with app.app_context():
        with write_transaction() as db:
            row = lookup_client.state(db, "omdb")
            row.blocked_until, row.block_reason = utcnow() + timedelta(minutes=2), "throttled"
            signals.on_new_videos(db, [add_video(db, "alien.mp4", "Alien", year=1979).id])
        _until_idle()
        assert [j.tier for j in jobs(get_db())] == [0]


def test_what_someone_put_in_front_stays_there(app, net, monkeypatch):
    monkeypatch.delenv(KEY_VARIABLE)
    with app.app_context():
        with write_transaction() as db:
            queue.enqueue(db, [("video", add_video(db, "alien.mp4", "Alien", year=1979).id, "moved")])
        _until_idle()
        assert [(j.reason, j.tier) for j in jobs(get_db())] == [("moved", 0)]


def test_a_server_that_turned_them_off_keeps_them_off(app, net):
    turn_off(app)
    with app.app_context(), write_transaction() as db:
        signals.on_new_videos(db, [add_video(db, "heat.mp4", "Heat", year=1995).id])
    with app.app_context():
        assert turn() == "off" and jobs(get_db()) == [] and net.sent == []


# Writers, countries and the certificate; Fill new fields
# (Sanjuro’s docs/plans/2026-12-15-22-02-51-lookup-new-fields.md)

CARRIE = {
    "Response": "True", "Title": "Carrie", "Year": "1976", "Type": "movie", "imdbID": "tt0074285",
    "Plot": "A shy girl with telekinetic powers.", "Genre": "Horror", "Director": "Brian De Palma",
    "Writer": "Stephen King (novel), Lawrence D. Cohen (screenplay), Stephen King (characters)",
    "Actors": "Sissy Spacek, Piper Laurie, Amy Irving", "Country": "United States, Canada", "Rated": "R",
    "Language": "English", "Poster": "N/A",
}  # fmt: skip
OMDB_URL = "https://www.omdbapi.com/"


def test_omdb_gives_writers_countries_and_the_certificate():
    from sanjuro_lookups.providers.omdb import people

    record = OMDB.record_of(CARRIE, "movie")
    assert record.writer == ["Stephen King", "Lawrence D. Cohen"]
    assert record.country == ["United States", "Canada"] and record.rated == "R"
    assert people("Akira Kurosawa (story), Ryûzô Kikushima, Ryuzo Kikushima (screenplay)") == ["Akira Kurosawa", "Ryûzô Kikushima"]
    assert people("Sammy Davis, Jr. (story), Dean Martin, Sammy Davis, Jr. (screenplay)") == ["Sammy Davis, Jr.", "Dean Martin"]
    rat_pack = OMDB.record_of({**CARRIE, "Director": "Joel Coen, Ethan Coen", "Actors": "Sammy Davis, Jr., Dean Martin"}, "movie")
    assert rat_pack.director == ["Joel Coen", "Ethan Coen"] and rat_pack.cast == ["Sammy Davis, Jr.", "Dean Martin"]
    empty = OMDB.record_of({**CARRIE, "Writer": "N/A", "Country": "N/A", "Rated": "N/A"}, "movie")
    assert (empty.writer, empty.country, empty.rated) == ([], [], "")


def test_a_lookup_fills_writers_countries_and_the_certificate(app, net, admin):
    with app.app_context(), write_transaction() as db:
        video = add_video(db, "carrie.mp4", "Carrie", year=1976, values={"writer": ["Someone Else"]})
        video_id, video_id = video.id, video.id
        ref = public_ids.encode("video", video_id)
    turn_on(app)
    net.on(OMDB_URL, {"t": "Carrie", "type": "movie"}, CARRIE)
    net.on(OMDB_URL, {"i": "tt0074285", "plot": "full"}, CARRIE)
    compare = admin.get(f"/plugins/lookups/videos/{ref}/compare?provider=omdb&ref=tt0074285").data.decode()
    assert ">Writer<" in compare and ">Country<" in compare and ">Rated<" in compare
    assert 'name="use_country" value="1" checked' in compare and 'name="use_writer" value="1" aria' in compare
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        assert turn() == "matched"
        db = get_db()
        values = meta.values_of(db, [video_id])[video_id]
        assert values["writer"] == ["Someone Else"]  # someone's own: left alone
        assert values["country"] == ["Canada", "United States"] and values["rated"] == ["R"]
        assert {"country", "rated"} <= set(db.get(VideoSource, (video_id, "omdb")).filled)


def _matched(db, path, title, ref, *, kind="movie", values=None, series=None, episode=0, answer=None, age_days=40):
    """A work matched on OMDb before the new fields, its answer kept `age_days` ago (None: not kept)."""
    from sanjuro_lookups.models import LookupCache

    video = add_video(db, path, title, kind=kind, values=values, series=series, season=1 if series else 0, episode=episode)
    db.add(VideoSource(video_id=video.id, provider="omdb", ref=ref, filled=["description"]))
    if answer is not None:
        db.add(LookupCache(
            provider="omdb", key=lookup_client.key_for(OMDB_URL, {"i": ref, "plot": "full"}),
            body=json.dumps(answer), fetched_at=utcnow() - timedelta(days=age_days),
        ))  # fmt: skip
    return video


def _turns(n=10):
    found = []
    for _ in range(n):
        outcome = turn()
        if outcome == "empty":
            break
        found.append(outcome)
    return found


def test_fill_new_fields_reads_the_kept_answers(app, net):
    episode = {**CARRIE, "Title": "Pilot", "imdbID": "tt9000001", "Type": "episode", "Writer": "Vince Gilligan",
               "Country": "United States", "Rated": "TV-14", "Season": "1", "Episode": "1"}  # fmt: skip
    with app.app_context(), write_transaction() as db:
        carrie = _matched(db, "carrie.mp4", "Carrie", "tt0074285", answer=CARRIE, values={"country": ["Mine"]})
        pilot = _matched(db, "bb.mp4", "Pilot", "tt9000001", kind="episode", series="Breaking Bad", episode=1, answer=episode)
        gone = _matched(db, "gone.mp4", "Gone", "tt0000009", answer=None)
        nothing = add_video(db, "plain.mp4", "Plain", values={"director": ["Ridley Scott"]})
        ids = {"carrie": carrie.id, "pilot": pilot.id, "gone": gone.id, "nothing": nothing.id}
    net.on(OMDB_URL, {"i": "tt0000009", "plot": "full"}, {**CARRIE, "Title": "Gone", "imdbID": "tt0000009", "Writer": "A Writer"})
    walked(app)
    turn_on(app)
    with app.app_context():
        assert _turns() == ["filled", "filled", "filled"]
        db = get_db()
        values = meta.values_of(db, [ids["carrie"], ids["pilot"], ids["gone"]])
        assert values[ids["carrie"]]["writer"] == ["Lawrence D. Cohen", "Stephen King"]
        assert values[ids["carrie"]]["country"] == ["Mine"]  # someone's own: left alone
        assert values[ids["carrie"]]["rated"] == ["R"]
        assert values[ids["pilot"]]["writer"] == ["Vince Gilligan"] and values[ids["pilot"]]["rated"] == ["TV-14"]
        assert values[ids["gone"]]["writer"] == ["A Writer"]
        carrie_work = db.get(Video, ids["carrie"]).id
        assert db.get(VideoSource, (carrie_work, "omdb")).filled == ["description", "rated", "writer"]
        # Only the description was ever filled; the rest of what a lookup would write stays out.
        assert "genre" not in values[ids["carrie"]] and db.get(Video, ids["carrie"]).description == ""
        assert job_for(db, video_id=ids["nothing"]) is None
    # Two answers were kept, however old; only the one that wasn't cost a request.
    assert [params for _url, params in net.sent] == [{"i": "tt0000009", "plot": "full", "apikey": "test-key"}]


def test_fill_new_fields_waits_for_a_resting_omdb_only_without_a_kept_answer(app, net):
    with app.app_context(), write_transaction() as db:
        kept = _matched(db, "carrie.mp4", "Carrie", "tt0074285", answer=CARRIE).id
        _matched(db, "gone.mp4", "Gone", "tt0000009", answer=None)
        row = lookup_client.state(db, "omdb")
        row.blocked_until, row.block_reason = datetime(2100, 1, 1), "limit"
    turn_on(app)
    with app.app_context():
        assert [turn(), turn(), turn()] == ["filled", "later", "resting"]
        db = get_db()
        assert meta.values_of(db, [kept])[kept]["rated"] == ["R"]
    assert not net.sent


def test_fill_new_fields_asks_nothing_when_nothing_is_left_to_fill(app, net):
    with app.app_context(), write_transaction() as db:
        # Everything a fill would write is there already: even with its answer gone and OMDb resting, it isn't asked.
        full = _matched(db, "carrie.mp4", "Carrie", "tt0074285", values={"writer": ["W"], "country": ["C"], "rated": ["R"]}).id
        row = lookup_client.state(db, "omdb")
        row.blocked_until, row.block_reason = datetime(2100, 1, 1), "limit"
    turn_on(app)
    with app.app_context():
        assert turn() == "filled"
        db = get_db()
        assert meta.values_of(db, [full])[full]["writer"] == ["W"]
    assert not net.sent


def test_fill_new_fields_mends_directors_from_the_answer(app, net):
    fargo = {**CARRIE, "Title": "Fargo", "imdbID": "tt0116282", "Director": "Joel Coen, Ethan Coen",
             "Actors": "Sammy Davis, Jr., Dean Martin"}  # fmt: skip
    with app.app_context(), write_transaction() as db:
        full = {"writer": ["W"], "country": ["C"], "rated": ["R"]}
        joint = _matched(db, "fargo.mp4", "Fargo", "tt0116282", answer=fargo,
                         values={**full, "director": ["Ethan and Joel Coen"], "cast": ["Sammy Davis", "Jr.", "Dean Martin"]}).id  # fmt: skip
        kept = _matched(db, "carrie.mp4", "Carrie", "tt0074285", answer=CARRIE,
                        values={**full, "director": ["Sammy Davis, Jr."], "cast": ["Penn & Teller"]}).id  # fmt: skip
        alone = add_video(db, "plain.mp4", "Plain", values={"director": ["Bill Hobin, Michael Ross"]}).id
    walked(app)
    turn_on(app)
    with app.app_context():
        assert _turns() == ["filled", "filled"]
        db = get_db()
        values = meta.values_of(db, [joint, kept, alone])
        assert values[joint]["director"] == ["Ethan Coen", "Joel Coen"]
        assert values[joint]["cast"] == ["Dean Martin", "Sammy Davis, Jr."]
        # Nothing to mend: a director with a suffix and a cast that only looks joint stay, and no request is made.
        assert values[kept]["director"] == ["Sammy Davis, Jr."] and values[kept]["cast"] == ["Penn & Teller"]
        # No match to mend it from: left as it is.
        assert values[alone]["director"] == ["Bill Hobin, Michael Ross"]
        left = set(db.scalars(text("SELECT value FROM field_values")))
        assert not {"Ethan and Joel Coen", "Jr.", "Sammy Davis"} & left
        work = db.get(Video, joint).id
        assert {"director", "cast"} <= set(db.get(VideoSource, (work, "omdb")).filled)
    assert not net.sent


def test_moved_to_the_front_a_fill_job_is_a_lookup(app, net):
    with app.app_context(), write_transaction() as db:
        video_id = _matched(db, "carrie.mp4", "Carrie", "tt0074285", answer=CARRIE).id
    turn_on(app)
    net.on(OMDB_URL, {"t": "Carrie", "type": "movie"}, CARRIE)
    net.on(OMDB_URL, {"i": "tt0074285", "plot": "full"}, CARRIE)
    with app.app_context():
        bound = registry.get(KEY)
        walks.turn(bound, runner.local_now())
        db = get_db()
        job = job_for(db, video_id=video_id)
        assert job.reason == "fill"
        with write_transaction() as w:
            queue.handle().to_front(w, job.id)
        assert turn() == "matched"
        db = get_db()
        values = meta.values_of(db, [video_id])[video_id]
        assert values["rated"] == ["R"] and values["genre"] == ["Horror"]


def test_a_deleted_field_is_skipped_and_a_single_one_gets_one_value(app, net):
    from sanjuro.models import Field

    with app.app_context(), write_transaction() as db:
        # Deleted before the built-in fields were kept (`meta.BUILT_IN_FIELDS`).
        db.delete(db.scalar(meta.select(Field).where(Field.key == "rated")))
        db.scalar(meta.select(Field).where(Field.key == "country")).multi = False
        video_id = _matched(db, "carrie.mp4", "Carrie", "tt0074285", answer=CARRIE).id
    turn_on(app)
    with app.app_context():
        assert _turns() == ["filled"]
        db = get_db()
        values = meta.values_of(db, [video_id])[video_id]
        assert "rated" not in values and values["country"] == ["United States"]
        assert len(values["writer"]) == 2


def test_fill_new_fields_reads_are_indexed(app):
    from tests.test_library_data import plan

    with app.app_context():
        db = get_db()
        db.execute(text("ANALYZE"))
        checks = (
            "SELECT video_id FROM work_sources WHERE video_id IN (1, 2) AND provider = 'omdb'",
            "SELECT video_values.video_id, fields.key, field_values.value FROM video_values"
            " JOIN field_values ON field_values.id = video_values.value_id JOIN fields ON fields.id = field_values.field_id"
            " WHERE video_values.video_id IN (1, 2)",
            "SELECT body FROM lookup_cache WHERE provider = 'omdb' AND key = 'x'",
        )
        for sql in checks:
            steps = plan(db, sql, {})
            bad = [s for s in steps if (s.startswith("SCAN") and "fields" not in s) or "TEMP B-TREE" in s]
            assert not bad, (sql, steps)


# A key given to the server; the genres' mappings; its part of a backup


def test_a_key_given_to_the_server(app, monkeypatch):
    """The general variable, or OMDb's old one, comes before a key typed in the settings."""
    monkeypatch.delenv("SANJURO_OMDB_KEY", raising=False)
    monkeypatch.delenv(KEY_VARIABLE, raising=False)
    signup(app.test_client(), "alice")
    admin = new_client(app, "alice")
    with app.app_context(), write_transaction() as db:
        lookup_client.state(db, "omdb").api_key = "typed"

    def used():
        with app.app_context():
            return lookup_client.api_key(get_db().get(LookupProvider, "omdb"), OMDB)

    assert used() == "typed" and 'name="omdb_key"' in admin.get("/plugins/lookups/settings").data.decode()
    monkeypatch.setenv("SANJURO_OMDB_KEY", "old name")
    assert used() == "old name" and "<code>SANJURO_OMDB_KEY</code>" in admin.get("/plugins/lookups/settings").data.decode()
    monkeypatch.setenv(KEY_VARIABLE, "given")
    page = admin.get("/plugins/lookups/settings").data.decode()
    assert used() == "given" and f"<code>{KEY_VARIABLE}</code>" in page and 'name="omdb_key"' not in page


def test_an_unmapped_genre_says_which_provider_it_came_from(app, net):
    alien(app)
    turn_on(app)
    net.on("https://www.omdbapi.com/", {"t": "Alien", "type": "movie"}, ALIEN)
    net.on("https://www.omdbapi.com/", {"i": "tt0078748", "plot": "full"}, ALIEN)
    with app.app_context(), write_transaction() as db:
        walk.start(db)
    with app.app_context():
        assert turn() == "matched"
    signup(app.test_client(), "alice")
    page = new_client(app, "alice").get("/library/genres").data.decode()
    assert "Kaiju" in page and ">OMDb</span>" in page


FILES = ("Movies/Ikiru.mp4", "Movies/Ran.mp4", "Shows/Wire/S01E01.mp4")


def _stock(app, paths):
    signup(app.test_client(), "alice")
    with app.app_context(), write_transaction() as db:
        for path in paths:
            if path.startswith("Shows/"):
                add_video(db, path, "The Target", kind="episode", series="The Wire", season=1, episode=1)
            else:
                add_video(db, path, path[len("Movies/"):-len(".mp4")])


def test_matches_settings_and_the_key_travel(server, tmp_path):
    source, target = server(JOB_RUNNER="inline"), server(JOB_RUNNER="inline")
    _stock(source, FILES)
    _stock(target, reversed(FILES))
    with source.app_context(), write_transaction() as db:
        db.add(VideoSource(video_id=by_path(db, FILES[1]).id, provider="omdb", ref="tt0089881", filled=["description"]))
        db.add(SeriesSource(series_id=by_path(db, FILES[2]).series_id, provider="tvmaze", ref="7"))
        cfg = lookup_config.load(db)
        cfg.enabled = True
        lookup_config.save(db, cfg)
        row = lookup_client.state(db, "omdb")
        row.daily_budget, row.api_key = 450, "abc123"
    with target.app_context(), write_transaction() as db:
        lookup_client.state(db, "omdb").api_key = "mine"
    restore(target, make_backup(source, tmp_path))
    with target.app_context():
        db = get_db()
        assert db.get(VideoSource, (by_path(db, FILES[1]).id, "omdb")).filled == ["description"]
        assert db.get(SeriesSource, (by_path(db, FILES[2]).series_id, "tvmaze")).ref == "7"
        assert lookup_config.load(db).enabled
        row = db.get(LookupProvider, "omdb")
        assert (row.daily_budget, row.api_key) == (450, "abc123")
        # The queue is planned again: the titles without a match wait for a lookup; Ran has one.
        queued = set(db.scalars(text("SELECT subject_id FROM queue_jobs WHERE queue = 'lookups.lookups' AND subject_kind = 'video'")))
        assert queued == {by_path(db, path).id for path in (FILES[0], FILES[2])}


def test_a_copy_is_matched_with_what_the_other_was(app, tmp_path):
    folder = tmp_path / "content"
    folder.mkdir()
    with app.app_context():
        put(folder, "Alien (1979).mp4", b"alien bytes")
        run_scan(folder, probe=Probe())
        with write_transaction() as db:
            db.add(VideoSource(video_id=by_path(db, "Alien (1979).mp4").id, provider="omdb", ref="tt0078748", filled=["description"]))
        put(folder, "Backup/Alien copy.mp4", b"alien bytes")
        run_scan(folder, probe=Probe())
        db = get_db()
        source = db.get(VideoSource, (by_path(db, "Backup/Alien copy.mp4").id, "omdb"))
        assert (source.ref, source.filled) == ("tt0078748", ["description"])


def test_a_failed_lookup_is_tried_again_within_the_hour():
    assert (QUEUE.attempts, QUEUE.backoff_s) == (queue.ATTEMPTS, queue.BACKOFF_S) == (3, (600, 1200))
