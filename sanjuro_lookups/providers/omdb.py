"""OMDb (omdbapi.com): movies, series and episodes, from IMDb. Needs a key; a free key allows 1,000 requests a day.

- `?t=&y=&type=`: one title by its exact name; `?s=&y=&type=`: a search (10 a page); `?i=tt…&plot=full`: one
  title by its IMDb id; `?i=tt…&Season=N`: a season's episodes (numbers, titles, ids, no plots).
- OMDb's year is often the first US release, not the film's own (Seven Samurai is 1956, Good Will Hunting 1998),
  and `y=` matches it exactly: asked for Seven Samurai in 1954 it offers only a stray entry called "Seven Samurai
  (1954)". So titles are asked for without the year, which only scores them (`lookups.match`); the year is sent
  only to dig out a title a search without it buried (a remake under the better-known one).
- A movie costs one to three requests to find and one to read. A series costs one or two to find, one to read, one
  per season for its episodes, and one per episode for each episode's plot.
- Errors come back as `{"Response": "False", "Error": "…"}`, with HTTP 200 or 401.
"""

import json
import re

from sanjuro.plugin_api.library import fold
from sanjuro.plugin_api import subtitles
from .. import match
from ..base import SUFFIXES, Candidate, Provider, Record, year_of

URL = "https://www.omdbapi.com/"
NOT_FOUND = ("not found", "incorrect imdb id", "too many results")
_LETTERS = re.compile(r"^(?:\w ){1,}\w$")


def asked_as(title):
    """The title as OMDb is asked for it: letters a file name's dots became spaces go back to an acronym
    ("C H U D" is asked as "C.H.U.D.")."""
    title = (title or "").strip()
    return ".".join(title.split(" ")) + "." if _LETTERS.match(title) else title


def _empty(value):
    return value in (None, "", "N/A")


def _split(value):
    return [] if _empty(value) else [part.strip() for part in str(value).split(",") if part.strip()]


_ROLE = re.compile(r"\s*\([^)]*\)")


def people(value):
    """The people a credit names, once each: "Stephen King (novel), Lawrence D. Cohen (screenplay)" is Stephen King
    and Lawrence D. Cohen; someone credited twice ("(story)", "(screenplay)") is named once, by `fold`. A suffix
    after a comma stays with the name before it ("Sammy Davis, Jr.")."""
    if _empty(value):
        return []
    named = []
    for name in _split(_ROLE.sub("", str(value))):
        if name.casefold() in SUFFIXES and named:
            named[-1] = f"{named[-1]}, {name}"
        else:
            named.append(name)
    found = {}
    for name in named:
        found.setdefault(fold(name), name)
    return [name for key, name in found.items() if key]


def language_code(names):
    """The first language OMDb names that the subtitle code knows, as ISO 639-1."""
    for name in names:
        code = subtitles.TWO_LETTER.get(name)
        if code:
            return code
    return None


class Omdb(Provider):
    key = "omdb"
    label = "OMDb"
    needs_key = True
    kinds = frozenset({"movie", "series", "episode"})
    min_interval_s = 1.0
    daily_budget = 900
    # A free key's 1,000 a day: what the budget leaves is for lookups by hand.
    hand_headroom = 100
    episode_requests = True

    def classify(self, status, body):
        try:
            data = json.loads(body)
        except (ValueError, TypeError, UnicodeDecodeError):
            return None
        if not isinstance(data, dict) or data.get("Response") != "False":
            return None
        error = str(data.get("Error", "")).lower()
        if "limit" in error:
            return "limit"
        if "api key" in error:
            return "key"
        if any(text in error for text in NOT_FOUND):
            return "not_found"
        return "failed"

    def search(self, client, query):
        title = asked_as(query.title)
        params = {"t": title, "type": query.kind}
        found = []
        exact = client.json(URL, params)
        if exact:
            found.append(self._candidate(exact, query.kind))
            # The same title, in about the same year: that's it, and the search's request is saved.
            if fold(found[0].title) == fold(query.title) and match.near(query.year, found[0].year):
                return found
        listed = (client.json(URL, {"s": title, "type": query.kind}) or {}).get("Search") or []
        if query.year and not any(match.near(query.year, year_of(item.get("Year"))) for item in listed):
            listed += (client.json(URL, {"s": title, "type": query.kind, "y": query.year}) or {}).get("Search") or []
        for item in listed:
            if item.get("imdbID") not in {c.ref for c in found}:
                found.append(self._candidate(item, query.kind))
        return found

    def _candidate(self, item, kind):
        detail = item.get("Director") if not _empty(item.get("Director")) else ""
        if kind == "series" and not _empty(item.get("Year")):
            detail = str(item["Year"])
        return Candidate(
            provider=self.key,
            ref=item.get("imdbID", ""),
            title=item.get("Title", ""),
            kind=kind,
            year=year_of(item.get("Year")),
            poster=None if _empty(item.get("Poster")) else item["Poster"],
            detail=detail or "",
            ids={"imdb": item.get("imdbID", "")},
        )

    def record(self, client, ref, kind):
        data = client.json(URL, {"i": ref, "plot": "full"})
        if not data:
            return None
        return self._record(data, kind)

    def record_of(self, data, kind):
        """A record from an answer to `?i=…&plot=full` (as `record` reads it, or as it was kept)."""
        return self._record(data, kind)

    def _record(self, data, kind):
        return Record(
            provider=self.key,
            ref=data.get("imdbID", ""),
            kind=kind,
            title="" if _empty(data.get("Title")) else data["Title"],
            year=year_of(data.get("Year")),
            description="" if _empty(data.get("Plot")) else data["Plot"],
            genres=_split(data.get("Genre")),
            director=people(data.get("Director")),
            cast=people(data.get("Actors")),
            writer=people(data.get("Writer")),
            country=_split(data.get("Country")),
            rated="" if _empty(data.get("Rated")) else str(data["Rated"]).strip(),
            language=language_code(_split(data.get("Language"))),
            poster=None if _empty(data.get("Poster")) else data["Poster"],
            ids={"imdb": data.get("imdbID", "")},
            season=int(data["Season"]) if str(data.get("Season", "")).isdigit() else None,
            episode=int(data["Episode"]) if str(data.get("Episode", "")).isdigit() else None,
        )

    def find(self, client, ids):
        return ids.get("imdb") or None

    def episodes(self, client, ref):
        show = client.json(URL, {"i": ref})
        seasons = int(show["totalSeasons"]) if show and str(show.get("totalSeasons", "")).isdigit() else 0
        found = {}
        for season in range(1, seasons + 1):
            listing = client.json(URL, {"i": ref, "Season": season}) or {}
            for item in listing.get("Episodes") or []:
                number = str(item.get("Episode", ""))
                if not number.isdigit() or not item.get("imdbID"):
                    continue
                found[(season, int(number))] = Record(
                    provider=self.key,
                    ref=item["imdbID"],
                    kind="episode",
                    title="" if _empty(item.get("Title")) else item["Title"],
                    year=year_of(item.get("Released")),
                    ids={"imdb": item["imdbID"]},
                    season=season,
                    episode=int(number),
                )
        return found
