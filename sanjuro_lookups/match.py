"""Which candidate a video or series is: scored on the title (folded), the year and the kind.

One candidate scoring "sure", well ahead of the next, is a match. Otherwise the job needs a choice, with the best
few candidates kept for someone to pick from; a candidate whose title shares nothing with the video's isn't one.
A provider's year may be a year or two after the film's own (OMDb gives the first US release), so a gap of up to
`NEAR` years isn't held against it.
"""

import re

from sanjuro.plugin_api.library import fold

SURE = 0.9
# How far ahead of the next a sure candidate must be.
MARGIN = 0.15
KEEP = 5
# Years apart that still count as the same title's (a release abroad).
NEAR = 2
_ARTICLE = re.compile(r"^(the|a|an)\s+", re.IGNORECASE)
_IMDB = re.compile(r"\b(tt\d{7,10})\b")


def _forms(title):
    title = title or ""
    return {fold(title), fold(_ARTICLE.sub("", title))} - {""}


def same_title(title, other):
    """Whether two titles are the same, folded and whatever article they start with."""
    return bool(_forms(title) & _forms(other))


def near(year, other):
    """Whether two years could be the same title's (either missing counts)."""
    return not year or not other or abs(year - other) <= NEAR


def _title_points(title, candidate):
    mine, theirs = _forms(title), _forms(candidate.title)
    if mine & theirs:
        return 1.0
    if any(a in b or b in a for a in mine for b in theirs):
        return 0.55
    return 0.2


def related(title, candidate):
    """Whether a candidate's title has anything to do with the video's (one contains the other, folded)."""
    return _title_points(title, candidate) > 0.2


def score(title, year, candidate):
    """0–1.3: how well a candidate fits a title and year."""
    points = _title_points(title, candidate)
    if year and candidate.year:
        gap = abs(year - candidate.year)
        points += 0.3 if gap == 0 else (0.1 if gap == 1 else (0.0 if gap <= NEAR else -0.4))
    elif year or candidate.year:
        points -= 0.05  # one side has no year: a little less sure
    return round(points, 3)


def choose(title, year, candidates):
    """`(sure candidate or None, the best few related candidates, scored)`."""
    ranked = sorted((c for c in candidates if related(title, c)), key=lambda c: -score(title, year, c))
    best = ranked[:KEEP]
    if not ranked:
        return None, []
    top = score(title, year, ranked[0])
    second = score(title, year, ranked[1]) if len(ranked) > 1 else 0
    # Without a year, "sure" needs the title alone, and no one else with it.
    needed = SURE if year else 0.9
    if top >= needed and round(top - second, 3) >= MARGIN:
        return ranked[0], best
    return None, best


def imdb_id(text):
    """An IMDb id in what someone pasted (an id or a link), or None."""
    found = _IMDB.search(text or "")
    return found.group(1) if found else None
