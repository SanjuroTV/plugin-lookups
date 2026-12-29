"""What a provider takes and gives, whichever provider it is.

A provider (`lookups.providers`) turns a `Query` into `Candidate`s, a candidate's ref into a `Record`, and a
series' ref into its episodes. It never opens connections, sleeps or counts requests: it asks the `Client` it's
given (`lookups.client`), which paces, counts, caches and notices throttling for it.
"""

from dataclasses import asdict, dataclass, field

KINDS = ("movie", "series", "episode")


@dataclass
class Query:
    title: str
    kind: str  # movie or series (episodes are found through their series)
    year: int | None = None


@dataclass
class Candidate:
    provider: str
    ref: str
    title: str
    kind: str
    year: int | None = None
    poster: str | None = None
    # A line under the title: a director, the years a series ran, its country.
    detail: str = ""
    # Its ids on other providers ({"imdb": "tt…"}).
    ids: dict = field(default_factory=dict)

    def to_json(self):
        return asdict(self)

    @classmethod
    def from_json(cls, data):
        return cls(**{k: data.get(k) for k in cls.__dataclass_fields__ if k in data})


@dataclass
class Record:
    """A title as a provider has it. Every field may be missing (None or empty)."""

    provider: str
    ref: str
    kind: str
    title: str = ""
    year: int | None = None
    description: str = ""
    # The provider's own words; `library.genres` maps them.
    genres: list = field(default_factory=list)
    director: list = field(default_factory=list)
    cast: list = field(default_factory=list)
    # People, one each (their role in the credit left out), and countries, as the provider writes them.
    writer: list = field(default_factory=list)
    country: list = field(default_factory=list)
    # The rating certificate ("PG-13", "TV-14", "Not Rated"), or "".
    rated: str = ""
    # ISO 639-1, or None.
    language: str | None = None
    poster: str | None = None
    ids: dict = field(default_factory=dict)
    season: int | None = None
    episode: int | None = None


class Provider:
    key = ""
    label = ""
    needs_key = False
    kinds = frozenset()
    # Defaults; the admin can lower the budget (None: no daily cap).
    min_interval_s = 1.0
    daily_budget = None
    # Requests a day past the budget for lookups by hand (`lookups.client`).
    hand_headroom = 0
    # Whether an episode listing lacks descriptions, so each episode is a request of its own.
    episode_requests = False

    def search(self, client, query):
        """Candidates for a query, best first."""
        raise NotImplementedError

    def record(self, client, ref, kind):
        """The record for a ref, or None when the provider has none."""
        raise NotImplementedError

    def find(self, client, ids):
        """A ref for one of `ids` (another provider's ids), or None. Costs at most one request."""
        return None

    def episodes(self, client, ref):
        """`{(season, episode): Record}` for a series; records may lack descriptions (`episode_requests`)."""
        raise NotImplementedError

    def specials(self, client, ref):
        """A series' specials that have no episode number, as records with the season they're listed in."""
        return []

    def classify(self, status, body):
        """What a response means beyond its HTTP status: None (as usual), "not_found", "throttled", "key"."""
        return None


# Name suffixes, by `casefold`: one alone between commas belongs to the name before it ("Sammy Davis, Jr.").
SUFFIXES = frozenset({"jr", "jr.", "sr", "sr.", "ii", "iii", "iv"})


def year_of(text):
    """The first four-digit year in `text` ("2005–2013", "1999-03-31"), or None."""
    if not text:
        return None
    digits = str(text)[:4]
    return int(digits) if digits.isdigit() and 1800 <= int(digits) <= 2200 else None
