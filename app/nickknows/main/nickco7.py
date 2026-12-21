"""What /nickco7 adds to the project portfolio: screenshots and logos.

Screenshots are matched by hostname, or by name for projects with no site of
their own, so they attach whichever source the portfolio came from (IdeaBRD or
the static fallback). A project with no screenshot shows its logo (a copy of the
repo's idea_logo.png, since some of those repos are private), and failing that a
lettered tile. To add either, drop a file in static/projects/ and list it here.
"""
from urllib.parse import urlparse

SCREENSHOTS = {
    'v1.defs.bet': 'projects/defs-dev.png',
    'www.ratetheslopes.com': 'projects/ratetheslopes.png',
    'whokan.nickknows.net': 'projects/whokan.png',
    'skimoviesongs.com': 'projects/skimoviesongs.png',
    'skitunes.nickknows.net': 'projects/skimoviesongs.png',
    'hydrow.nickknows.net': 'projects/hydrow-web.png',
    'ideabrd.nickknows.net': 'projects/ideabrd.png',
    'notebooks.nickknows.net': 'projects/notebook-web.png',
    'sharp-edge.nickknows.net': 'projects/sharp-edge.png',
    'tiskit.nickknows.net': 'projects/tiskit.png',
    'trout-temps.nickknows.net': 'projects/trout-temps.png',
    'whoyagot.nickknows.net': 'projects/whoyagot.png',
    'mvderby.nickknows.net': 'projects/mvderby.png',
    'propstory.nickknows.net': 'projects/propstory.png',
}

SCREENSHOTS_BY_NAME = {
    'Foreal Ski': 'projects/forealski.png',
    'NFL-API': 'projects/nfl-api.png',
    'NFL Projections': 'projects/nfl-projections.png',
}

LOGOS = {
    'Hench': 'projects/hench-logo.png',
    'Gingi': 'projects/gingi-logo.png',
    'BabyBoo': 'projects/babyboo-logo.png',
    'Simposal': 'projects/simposal-logo.png',
}

def with_showcase(groups):
    """The portfolio groups with images attached. Copies, because the source lists are shared and cached."""
    shown = [
        (key, title, blurb, [
            {**p,
             'screenshot': (SCREENSHOTS.get(urlparse(p.get('live') or '').hostname)
                            or SCREENSHOTS_BY_NAME.get(p['name'])),
             'logo': LOGOS.get(p['name'])}
            for p in projects])
        for key, title, blurb, projects in groups]
    return shown
