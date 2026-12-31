"""
NFL-API data, shaped like the CSVs the Celery worker used to write.

The NFL pages were built on files the worker produced — weekly stats, team
schedules, snap counts, opportunity tables, top-10 leaderboards — and refreshed
only when a page found a file missing or more than a week old. Every one of
those tables is now served by the NFL-API, so each function here fetches the
endpoint and returns a DataFrame with the columns and scale the old file had.
The views keep their shaping code unchanged; only the source moved.

Each returns None when the API fails or has nothing for the query, and the
caller says so on the page rather than falling back to a file nothing refreshes.
"""
import logging

import pandas as pd
from flask import url_for

from . import nfl_api_client

logger = logging.getLogger(__name__)

# In-season tables move daily at most; a page view should not cost a round trip.
TTL = 900


def _frame(path, **params):
    try:
        # A season of player stats can take 10 s to start arriving.
        payload = nfl_api_client.get_cached(path, ttl=TTL, timeout=30, **params)
    except nfl_api_client.NflApiError as e:
        logger.warning("NFL-API %s failed: %s", path, e)
        return None
    if nfl_api_client.is_no_data(payload):
        return None
    data = payload.get('data') if isinstance(payload, dict) else payload
    if not data:
        return None
    return pd.DataFrame(data)


def weekly_stats(season):
    """Weekly player stats, regular season and post, nfl_data_py column names.

    The stats endpoint carries no headshot, which the player page leads with;
    the season's rosters do, keyed by the same gsis id.
    """
    df = _frame('/players/stats', season=season)
    if df is None or 'headshot_url' in df:
        return df
    ros = _frame('/players/rosters', season=season)
    if ros is not None and 'headshot_url' in ros:
        heads = (ros.dropna(subset=['headshot_url'])
                 .drop_duplicates('player_id')[['player_id', 'headshot_url']])
        df = df.merge(heads, on='player_id', how='left')
    if 'headshot_url' not in df:
        df['headshot_url'] = None
    df['headshot_url'] = df['headshot_url'].fillna('')
    return df


def team_results(team, season):
    """The team's games, with ``is_home``. Scores are null for games not played."""
    return _frame(f'/teams/{team}/results', season=season)


def team_schedule(team, season):
    """Completed games, game_id rendered as a link to the play-by-play page."""
    df = team_results(team, season)
    if df is None:
        return None
    df = df.dropna(subset=['away_score']).sort_values('week')
    df['game_id'] = [
        f'<a href="{url_for("game_pbp", game=g, year=season)}">{away} vs. {home}</a>'
        for g, away, home in zip(df['game_id'], df['away_team'], df['home_team'])]
    return df


def team_records(season):
    """abbr -> regular-season record, ties counted. Empty when the API has none."""
    df = _frame('/teams/records', season=season)
    return {} if df is None else {r['team']: r for r in df.to_dict('records')}


def points_allowed(team, season):
    """Opponent players' weekly lines in games against ``team``.

    The worker built this by joining the schedule to opponent rosters and
    weekly stats; the API serves it directly. ``player_display_name`` is the
    column the FPA charts and tables were keyed on.
    """
    df = _frame(f'/teams/{team}/fpa', season=season)
    if df is None:
        return None
    return df.rename(columns={'player_name': 'player_display_name'})


def fpa_summary(season):
    """Average fantasy points allowed per position, one row per team.

    The raw PPR series the page has always charted. `fpa_adjusted` is the one
    to read next to it.
    """
    df = _frame('/fpa/', season=season)
    if df is None:
        return None
    return df.rename(columns={'team': 'Team Name', 'qb': 'QB', 'rb': 'RB',
                              'wr': 'WR', 'te': 'TE'})[['Team Name', 'QB', 'RB', 'WR', 'TE']]


def team_fpa(team, season):
    """One defense's row of `fpa_summary`: points allowed per game by position."""
    df = fpa_summary(season)
    row = None if df is None else df[df['Team Name'] == team]
    if row is None or row.empty:
        return dict.fromkeys(('QB', 'RB', 'WR', 'TE'))
    return row.iloc[0].drop('Team Name').to_dict()


def fpa_adjusted(season):
    """Schedule-adjusted FPA -- a grade per position, and the schedule faced.

    Raw FPA cannot tell a soft defence from one that drew the best players at
    the position: both show up as a lot of points allowed. This table can.
    `Faced` is what the players a defence lined up against were averaging
    entering those games, so a high number there is a hard schedule rather than
    an opening, and the grade already has it subtracted -- 50 is league average,
    higher is softer and better to target.

    Returns `(frame, note)`. The frame is None until the season has enough
    football for a baseline (three prior games per player), and the note says
    so in words the page can print.
    """
    try:
        payload = nfl_api_client.get_cached('/fpa/', ttl=TTL, season=season)
    except nfl_api_client.NflApiError as e:
        logger.warning('NFL-API /fpa/ failed: %s', e)
        return None, None
    if nfl_api_client.is_no_data(payload) or not payload.get('data'):
        return None, None
    if not payload.get('adjusted'):
        return None, payload.get('adjusted_note')

    renames = {'team': 'Team Name'}
    keep = ['Team Name']
    for pos in ('qb', 'rb', 'wr', 'te'):
        renames[f'{pos}_grade'] = f'{pos.upper()} Grade'
        renames[f'{pos}_faced'] = f'{pos.upper()} Faced'
        keep += [f'{pos.upper()} Grade', f'{pos.upper()} Faced']
    df = pd.DataFrame(payload['data']).rename(columns=renames)
    missing = [c for c in keep if c not in df.columns]
    if missing:
        logger.warning('NFL-API /fpa/ is missing %s', missing)
        return None, None
    return df[keep], payload.get('adjusted_note')


def snap_counts(team, season):
    """Snap counts for one team.

    The API reports percentages as whole numbers (6.0) where nflverse's file
    had fractions (0.06), and has no opponent column; both are put back.
    """
    df = _frame(f'/teams/{team}/snap-counts', season=season)
    if df is None:
        return None
    df = df.rename(columns={'player_name': 'player'})
    for col in ('offense_pct', 'defense_pct', 'st_pct'):
        if col in df:
            df[col] = pd.to_numeric(df[col], errors='coerce') / 100.0
    games = team_results(team, season)
    if games is not None and len(games):
        opp = {int(r.week): (r.away_team if r.home_team == team else r.home_team)
               for r in games.itertuples()}
        df['opponent'] = df['week'].map(lambda w: opp.get(int(w)))
    else:
        df['opponent'] = None
    return df


def snap_totals(team, season):
    """Season snap totals per player, most snaps first. Same request as `snap_counts`."""
    try:
        payload = nfl_api_client.get_cached(f'/teams/{team}/snap-counts', ttl=TTL, season=season)
    except nfl_api_client.NflApiError as e:
        logger.warning("NFL-API snap totals for %s failed: %s", team, e)
        return []
    return payload.get('totals') or []


def opportunities(season):
    """Weekly opportunity rows. Same columns and scale as the worker's file."""
    df = _frame('/opportunities/', season=season)
    if df is None:
        return None
    if 'player_display_name' not in df:
        df['player_display_name'] = df['player_name']
    return df


def opportunity_trends(season):
    return _frame('/opportunities/trends/', season=season)


def opportunity_weekly(season):
    """Week-by-week series per player with a direction call, as the API sends it.

    Not a frame: the page draws it, so the payload goes through untouched and
    the trend arithmetic stays in the NFL-API where the tables also read it.
    None when the API fails or has nothing yet.
    """
    try:
        # Longer than the default: the first request of a quarter-hour makes
        # the API walk a season of play-by-play.
        payload = nfl_api_client.get_cached(
            '/opportunities/weekly/', ttl=TTL, timeout=30, season=season)
    except nfl_api_client.NflApiError as e:
        logger.warning("NFL-API /opportunities/weekly/ failed: %s", e)
        return None
    if nfl_api_client.is_no_data(payload) or not isinstance(payload, dict):
        return None
    return payload if payload.get('data') else None


LEADERS = {
    'pass_agg': ('passing_yards', 'Total Passing Yards'),
    'pass_td_agg': ('passing_tds', "Total Passing TD's"),
    'rush_yds_agg': ('rushing_yards', 'Total Rushing Yards'),
    'rush_td_agg': ('rushing_tds', "Total Rushing TD's"),
    'rec_yds_agg': ('receiving_yards', 'Total Receiving Yards'),
    'rec_td_agg': ('receiving_tds', "Total Receiving TD's"),
}


def leaders(season, n=10):
    """The home page's six top-10 tables, or None when any is unavailable."""
    out = {}
    for key, (stat, label) in LEADERS.items():
        df = _frame('/stats/leaders/', season=season, stat=stat, limit=n)
        if df is None:
            return None
        out[key] = df.rename(columns={'player_name': 'Player Name', 'value': label})[
            ['Player Name', label]]
    return out
