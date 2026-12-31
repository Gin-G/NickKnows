# NickKnows — working notes

The personal site at **nickknows.net**: Flask on Gunicorn (`app/gunicorn.conf.py`),
with Redis behind it, deployed to Kubernetes via `helm_knows/`. The NFL section
is the part under active change; it is a **presentation layer over NFL-API**,
not a second analytics stack.

This file holds the things that are not inferable from reading the code.

## Where the NFL data comes from

`app/nickknows/nfl/nfl_api_client.py` is the only route to NFL data, and it
talks to the **in-cluster Service DNS**:

```
http://nfl-api.nfl-api.svc.cluster.local:8000
```

Not the public hostname. `nfl-api.nickknows.net` sits behind a Cloudflare
bot-challenge that 403s server-to-server requests, so a pod calling the public
host fails in a way that looks like the API being down. Override `NFL_API_URL`
for local dev against the public host.

The client caches (`NFL_API_CACHE_TTL`, default 1 hour) because the endpoints
it reads — grades, ratings, teams — change at most daily. `nfl/warm.py` refreshes
the current season's stats and rosters every 30 min in the background (started
by `gunicorn.conf.py`), so `/NFL` never makes a visitor wait for them.

**The migration direction is one-way: computation moves OUT of here and into
NFL-API.** If a page needs a number this repo currently computes locally, the
default is to add or extend an NFL-API endpoint and have the client read it,
rather than growing the pandas code here. `api_frames.py` is the adapter layer
for that.

## Where the NickCo7 page comes from

`/nickco7` (Nick CO; `/ai-dev` redirects to it) reads IdeaBRD's public page (`main/ideabrd_client.py`) over the
in-cluster Service `ideabrd-backend.ideabrd.svc.cluster.local:8000`, for the
same Cloudflare reason as NFL-API. To add a project, flag the idea public in
IdeaBRD, not here. `main/ai_projects.py` is only the fallback, shown while
IdeaBRD is unreachable or has nothing flagged.

`main/nickco7.py` maps each site's hostname to its screenshot.

## Running the tests

```bash
cd app
NP=/home/gin-g/miniforge3/pkgs/numpy-1.26.4-py310hb13e2d6_0/lib/python3.10/site-packages
PYTHONPATH=.:$NP /home/gin-g/miniforge3/bin/python -m pytest tests/ -q
```

CI runs the same suite. ~5 s. The same interpreter constraint as the sibling repos: the system Python's
sklearn/numpy pairing is broken and there is no network for pip, so `$NP` is a
numpy 1.26 shim that has to sit ahead of it on the path.

## Deploying

Helm chart in `helm_knows/`, plus `Dockerfile` (web) and `Dockerfile.broker`
(Celery). `argo-workflow.yaml` drives the build. Two images, so a change to
shared code needs both rebuilt — a web-only rebuild leaves the worker running
the old code, which presents as a page that works on refresh and not on the
background task.

Commit and push **only when asked**.

## Conventions

- The NFL pages use their own base template (`templates/nfl-base.html`) and
  navbar; new NFL pages extend that, not the site-wide one.
- Keep the client thin. Retries, caching and error shape belong in
  `nfl_api_client.py`; views should not catch `requests` exceptions
  individually.
- `NflApiError` is the single failure type the views handle.
