"""Keeps the current season's player stats cached, so no visitor waits on them.

The player pages need the whole season's weekly stats and rosters (~20 MB, 12+ s
from the NFL-API), /NFL its six leaderboards, and the
opportunity pages a walk of the season's plays (15+ s). A thread fetches them at startup
and every half hour. The entries outlive the interval, so a failed fetch or a short API
outage leaves the last good copy serving.

Started from gunicorn.conf.py, so tests and local runs don't get it.
"""
import logging
import threading
import time

from . import api_frames, nfl_api_client

logger = logging.getLogger(__name__)

REQUESTS = [('/players/stats', {}), ('/players/rosters', {})] + [
    ('/stats/leaders/', {'stat': stat, 'limit': 10}) for stat, _ in api_frames.LEADERS.values()] + [
    (f'/opportunities/{part}', {}) for part in ('weekly/', '', 'trends/')]
INTERVAL = 1800
KEEP = 2 * INTERVAL + 300
RETRY = 60


def warm(season):
    """Fetch each path afresh. True when all succeeded."""
    ok = True
    for path, params in REQUESTS:
        try:
            nfl_api_client.refresh(path, ttl=KEEP, timeout=60, season=season, **params)
        except Exception as e:  # the thread must survive anything the API sends
            logger.warning("Warming %s failed: %s", path, e)
            ok = False
    return ok


def _run(current_season):
    while True:
        time.sleep(INTERVAL if warm(current_season()) else RETRY)


def start(current_season):
    threading.Thread(target=_run, args=(current_season,), name='nfl-warm', daemon=True).start()
