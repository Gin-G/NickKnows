"""NFL pages over canned NFL-API payloads: right numbers, right links."""
import os
import sys
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from nickknows import app
from nickknows.nfl import nfl_api_client as c

app.config['SECRET_KEY'] = 'test-secret-key'  # CI has none, and the year lives in the session

GAME = {'game_id': '2026_01_GB_CHI', 'season': 2026, 'week': 1, 'away_team': 'GB',
        'home_team': 'CHI', 'away_score': 20, 'home_score': 20, 'result': 0,
        'overtime': 1, 'spread_line': 1.0, 'total_line': 44.0}
PLAY = {'offense': {'total_plays': 900, 'pass_rate': 0.6}, 'defense': {'sack_rate': 0.05}}
API = {
    '/teams/': [{'team_abbr': 'GB', 'team_division': 'NFC North', 'team_color': '#203731',
                 'team_logo_espn': 'gb.png'}],
    '/teams/records': [{'team': 'GB', 'record': '9-6-1', 'games': 16}],
    '/teams/GB/results': [{**GAME, 'old_game_id': 'zz-raw'}],
    '/teams/GB/fpa': [{'week': 1, 'opponent': 'CHI', 'player_id': 'raw-id', 'position': 'WR',
                       'player_name': 'DJ Moore', 'fantasy_points_ppr': 14.32,
                       'receiving_yards': 83.0}],
    '/fpa/': [{'team': 'GB', 'qb': 13.8, 'rb': 25.49, 'wr': 32.53, 'te': 9.7}],
    '/players/rosters': [{'player_name': "Ja'Marr O'Neil", 'player_id': '1', 'team': 'GB',
                          'position': 'WR', 'status': 'ACT', 'week': 1}],
    '/teams/GB/snap-counts': [
        {'player_name': 'Jordan Love', 'position': 'QB', 'week': w, 'offense_snaps': 60 + w,
         'offense_pct': 100, 'defense_snaps': 0, 'defense_pct': 0, 'st_snaps': 2,
         'st_pct': 5, 'player_id': 'L', 'total_snaps': 62 + w} for w in (1, 2)],
    '/pbp/': [{'qtr': 1, 'time': '15:00', 'posteam': None, 'down': None, 'desc': 'GAME'},
              {'qtr': 1, 'time': '14:55', 'posteam': 'GB', 'down': 1, 'epa': 0.123,
               'desc': 'J.Love pass <short> right'}],
}


def fake_get(path, **params):
    if path == '/coaches/Matt LaFleur/grades':
        return {'grades': [{'season': s, 'teams': ['GB'], 'record': r, 'win_percentage': 56.2,
                            'win_letter_grade': 'B'} for s, r in ((2025, '9-7-1'), (2026, '9-6-1'))]}
    if path == '/coaches/Matt LaFleur/breakdown':
        return {'data': [{'season': 2025, **PLAY},
                         {'season': 2026, 'offense': {'total_plays': 0, 'pass_rate': 0.0}}]}
    if path not in API:
        raise c.NflApiError(path)
    return {'status': 'success', 'data': API[path], 'totals': [
        {'player_id': 'L', 'player_name': 'Jordan Love', 'position': 'QB', 'games': 2,
         'offense_snaps': 123, 'defense_snaps': 0, 'st_snaps': 4, 'total_snaps': 127}]}


@pytest.fixture
def page():
    c._cache.clear()
    with patch.object(c, 'get', side_effect=fake_get):
        client = app.test_client()
        yield lambda url: client.get(url)
    c._cache.clear()


def test_team_page_shows_the_apis_record_and_points_allowed(page):
    body = page('/NFL/Team/GB?year=2026').get_data(as_text=True)
    assert '9-6-1 (16 games)' in body and '32.53' in body
    assert '>NFC North<' in body
    assert 'href="/NFL/PbP/2026_01_GB_CHI?year=2026"' in body


def test_team_tables_are_readable(page):
    body = page('/NFL/Team/Schedule/GB/Green Bay Packers?year=2026').get_data(as_text=True)
    assert 'zz-raw' not in body and '<th>Total line</th>' in body and '<td>44</td>' in body
    assert 'href="/NFL/PbP/2026_01_GB_CHI?year=2026"' in body
    with patch('nickknows.nfl.views._team_fpa_plots'):
        fpa = page('/NFL/Team/FPA/GB/Green Bay Packers?year=2026').get_data(as_text=True)
    for body in (fpa, page('/NFL/Team/Results/GB/Green Bay Packers?year=2026').get_data(as_text=True)):
        assert '<td>14.32</td>' in body and '<td>83</td>' in body and 'raw-id' not in body


def test_roster_links_reach_the_player_page(page):
    body = page('/NFL/Roster/GB/Green Bay Packers?year=2026').get_data(as_text=True)
    assert "/NFL/Player/Ja" in body and 'www.nickknows.net/NFL' not in body
    assert '%0A' not in body and 'dtype' not in body


def test_play_by_play(page):
    r = page('/NFL/PbP/2026_01_GB_CHI?year=2026')
    body = r.get_data(as_text=True)
    assert r.status_code == 200 and '0.12' in body
    assert 'J.Love pass &lt;short&gt; right' in body
    assert '&lt;NA&gt;' not in body and '>None<' not in body


def test_snap_history(page):
    r = page('/NFL/SnapCounts/player/GB/Jordan Love?year=2026')
    body = r.get_data(as_text=True)
    assert r.status_code == 200 and 'Peak Usage Week' in body and '64 total snaps' in body


def test_team_snaps_by_group(page):
    r = page('/NFL/SnapCounts/GB/Green Bay Packers?year=2026')
    body = r.get_data(as_text=True)
    assert r.status_code == 200
    assert 'Quarterbacks' in body and '<td>123</td>' in body and '<td>4</td>' in body
    assert '62' in body and 'Tight Ends' not in body


def test_coach_page_has_a_row_per_season_and_no_numbers_without_plays(page):
    body = page('/NFL/Coaches/Matt LaFleur').get_data(as_text=True)
    assert body.index('9-6-1') < body.index('9-7-1')
    assert '60.0%' in body and '0.0%</td>' not in body.replace('60.0%', '').replace('5.0%', '')


@pytest.mark.parametrize('url', ['/NFL/Team/GB', '/NFL/Coaches/Matt LaFleur', '/NFL/PbP/x',
                                 '/NFL/SnapCounts', '/NFL/Roster/GB/Green Bay Packers'])
def test_api_down_is_not_a_500(url):
    c._cache.clear()
    with patch.object(c, 'get', side_effect=c.NflApiError('down')):
        assert app.test_client().get(url).status_code < 500
