"""TVmaze (tvmaze.com): series and episodes. No key; 20 requests per 10 seconds per address, HTTP 429 beyond.

- `/search/shows?q=`: shows by name; `/lookup/shows?imdb=tt…`: a show by its IMDb id;
  `/shows/{id}?embed[]=cast`: one show and its cast; `/shows/{id}/episodes`: every episode, with summaries, in
  one request.
- Summaries are HTML; they're turned into plain text.
"""

import html
import re

from sanjuro.plugin_api import subtitles
from ..base import Candidate, Provider, Record, year_of

URL = "https://api.tvmaze.com"
CAST = 8
_TAG = re.compile(r"<[^>]+>")
_BREAK = re.compile(r"</p>\s*<p>|<br\s*/?>", re.IGNORECASE)


def plain(text):
    """HTML summary as plain text: paragraphs become blank lines, entities are decoded."""
    if not text:
        return ""
    text = _BREAK.sub("\n\n", text)
    return html.unescape(_TAG.sub("", text)).strip()


def _image(show):
    image = show.get("image") or {}
    return image.get("original") or image.get("medium")


class Tvmaze(Provider):
    key = "tvmaze"
    label = "TVmaze"
    needs_key = False
    kinds = frozenset({"series", "episode"})
    min_interval_s = 0.6
    daily_budget = None

    def search(self, client, query):
        found = []
        for item in client.json(f"{URL}/search/shows", {"q": query.title}) or []:
            show = item.get("show") or {}
            if show.get("id") is None:
                continue
            premiered, ended = year_of(show.get("premiered")), year_of(show.get("ended"))
            network = (show.get("network") or show.get("webChannel") or {}).get("name") or ""
            span = f"{premiered}–{ended or ''}" if premiered else ""
            found.append(
                Candidate(
                    provider=self.key,
                    ref=str(show["id"]),
                    title=show.get("name", ""),
                    kind="series",
                    year=premiered,
                    poster=_image(show),
                    detail=" · ".join(part for part in (span, network) if part),
                    ids={k: v for k, v in (show.get("externals") or {}).items() if v and k == "imdb"},
                )
            )
        return found

    def find(self, client, ids):
        if not ids.get("imdb"):
            return None
        show = client.json(f"{URL}/lookup/shows", {"imdb": ids["imdb"]})
        return str(show["id"]) if show and show.get("id") is not None else None

    def record(self, client, ref, kind):
        show = client.json(f"{URL}/shows/{ref}", {"embed[]": "cast"})
        if not show:
            return None
        cast = [
            (entry.get("person") or {}).get("name")
            for entry in ((show.get("_embedded") or {}).get("cast") or [])[:CAST]
        ]
        imdb = (show.get("externals") or {}).get("imdb")
        return Record(
            provider=self.key,
            ref=str(show.get("id", ref)),
            kind="series",
            title=show.get("name") or "",
            year=year_of(show.get("premiered")),
            description=plain(show.get("summary")),
            genres=list(show.get("genres") or []),
            cast=[name for name in cast if name],
            language=subtitles.TWO_LETTER.get(show.get("language") or ""),
            poster=_image(show),
            ids={"imdb": imdb} if imdb else {},
        )

    def episodes(self, client, ref):
        found = {}
        for item in client.json(f"{URL}/shows/{ref}/episodes") or []:
            season, number = item.get("season"), item.get("number")
            if not isinstance(season, int) or not isinstance(number, int):
                continue  # specials have no number
            found[(season, number)] = Record(
                provider=self.key,
                ref=str(item.get("id", "")),
                kind="episode",
                title=item.get("name") or "",
                year=year_of(item.get("airdate")),
                description=plain(item.get("summary")),
                season=season,
                episode=number,
            )
        return found
