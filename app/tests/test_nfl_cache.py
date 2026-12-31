"""The NFL-API cache: background refresh, and expired entries let go."""
import os
import sys
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from nickknows.nfl import api_frames, nfl_api_client as c, warm


@pytest.fixture(autouse=True)
def empty_cache():
    c._cache.clear()
    yield
    c._cache.clear()


def test_warmed_pages_make_no_request():
    row = {'player_id': '1', 'player_name': 'A', 'value': 5, 'headshot_url': 'u'}
    with patch.object(c, 'get', return_value={'data': [row]}):
        assert warm.warm(2026)
    with patch.object(c, 'get', side_effect=AssertionError('fetched')):
        assert len(api_frames.leaders(2026)) == len(api_frames.LEADERS)
        assert len(api_frames.weekly_stats(2026)) == 1


def test_failed_refresh_keeps_the_old_copy():
    with patch.object(c, 'get', return_value={'data': [1]}):
        warm.warm(2026)
    with patch.object(c, 'get', side_effect=c.NflApiError('down')):
        assert not warm.warm(2026)
        assert c.get_cached('/players/stats', season=2026) == {'data': [1]}


def test_expired_entries_are_dropped():
    with patch.object(c, 'get', return_value={}):
        c.refresh('/players/stats', ttl=-1, season=2020)
        c.refresh('/players/stats', season=2026)
    assert [k[1] for k in c._cache] == [(('season', 2026),)]
