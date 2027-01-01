# Lookups for Sanjuro

Fills in what your movies, series and episodes are, from [OMDb](https://www.omdbapi.com) and [TVmaze](https://www.tvmaze.com):
the year, description, genres and director, and if you like the cast, writers, countries, certificate, spoken language and
poster.

- **Only what's empty is filled.** Anything else is shown beside what's there now, for someone to choose. A field a person
  changes is theirs from then on.
- **By hand:** **Look up…** on a video's edit page, **Look up this series…** on a series, or the videos ticked in **Metadata**.
- **Automatic lookups**, on to begin with, look up what each scan finds. Turning them on again goes through the library first. The switch is in
  **Lookups → Settings**.
- When there's more than one close match, it waits in **Needs a choice** on the queue's page.

It sends the titles and years it looks up, and the providers' own ids, to those two services, and downloads posters. Nothing
else about the server is sent. With **Automatic lookups** off, nothing is sent until someone looks something up.

## Installing it

In Sanjuro, an admin installs it from **Library → Plugins → Browse**. TVmaze needs no key, and covers series. Movies need a
free key from OMDb: put it in **Lookups → Settings**, or give it to the server as `SANJURO_PLUGIN_LOOKUPS_OMDB_KEY`. The old
name, `SANJURO_OMDB_KEY`, works until version 2. Without a key, movies aren't queued. They are once a key is put in the settings. After giving
it to the server, press **Queue everything with no match** there.

What the providers give has terms of its own: TVmaze's is under CC BY-SA, and OMDb's under CC BY-NC, so not for commercial use.

## In the API

While this plugin is on, `GET /api/v1/videos/<id>` in Sanjuro's API has **`plugins.lookups.imdb_id`**: the video's IMDb id when a
lookup matched it on OMDb, else `null`.

## What's here

| Path | What it is |
|---|---|
| `sanjuro_lookups/__init__.py` | Its manifest (`PLUGIN`): everything it does and uses. |
| `sanjuro_lookups/providers/` | OMDb and TVmaze, each in a module. Another one is another module, listed in its `__init__.py`. |
| `sanjuro_lookups/client.py` | Asking a provider: its pace, its daily budget, resting when it's had enough, and the answers kept. |
| `sanjuro_lookups/match.py`, `engine.py`, `apply.py` | Picking the title it is, running a lookup, and writing what it found. |
| `sanjuro_lookups/queue.py`, `walk.py`, `worker.py`, `fill.py`, `signals.py` | What's looked up in the background, and in which order. |
| `sanjuro_lookups/web.py`, `admin.py`, `edits.py` | Its pages, its settings, and its part of Sanjuro's pages. |
| `sanjuro_lookups/backup.py` | Its part of a backup. |
| `tests/` | Its tests, which run on Sanjuro's own test server and call no provider. |

## Working on it

With a checkout of Sanjuro beside this one:

```
cd path/to/sanjuro
SANJURO_PLUGIN_PATH=path/to/plugin-lookups bin/dev run
bin/dev test-plugin path/to/plugin-lookups
```

`bin/dev flask plugins run lookups`, with the same `SANJURO_PLUGIN_PATH`, takes one turn of its queue.

## Releasing

1. Change `VERSION` in `sanjuro_lookups/__init__.py`, and commit.
2. Tag the commit `v` and the version (`v1.0.1`), and push the tag.

The release's notes are the titles of the pull requests since the one before that changed the plugin itself. People read
them when they're offered the update, so write those titles for them.

The **Release** workflow makes `lookups-<version>.zip` and publishes the release with it attached. Sanjuro's list of plugins
has it within about an hour.

## Licence

Apache License 2.0: see `LICENSE`.
