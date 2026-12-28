"""The providers, by key. Adding one: a module with a `base.Provider` subclass, listed here."""

from .omdb import Omdb
from .tvmaze import Tvmaze

PROVIDERS = {p.key: p for p in (Omdb(), Tvmaze())}


def get(key):
    return PROVIDERS.get(key)
