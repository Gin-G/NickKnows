"""What /nickco7 adds to the project portfolio: screenshots, and the tools that
live on this site rather than in a repo of their own.

Screenshots are matched by hostname, so they attach whichever source the
portfolio came from (IdeaBRD or the static fallback). A project with no
screenshot gets a lettered tile; to add one, drop a file in static/projects/
and list its host here.
"""
from urllib.parse import urlparse

SCREENSHOTS = {
    'v1.defs.bet': 'projects/defs-dev.png',
    'www.ratetheslopes.com': 'projects/ratetheslopes.png',
    'whokan.nickknows.net': 'projects/whokan.png',
    'skimoviesongs.com': 'projects/skimoviesongs.png',
    'hydrow.nickknows.net': 'projects/hydrow-web.png',
    'ideabrd.nickknows.net': 'projects/ideabrd.png',
    'notebooks.nickknows.net': 'projects/notebook-web.png',
    'sharp-edge.nickknows.net': 'projects/sharp-edge.png',
    'tiskit.nickknows.net': 'projects/tiskit.png',
    'trout-temps.nickknows.net': 'projects/trout-temps.png',
    'whoyagot.nickknows.net': 'projects/whoyagot.png',
    'mvderby.nickknows.net': 'projects/mvderby.png',
}

ON_THIS_SITE = [
    {
        'name': 'Job Description Parser',
        'status': 'deployed', 'progress': None,
        'summary': 'Breaks down a job description and pulls out the keywords that '
                   'actually matter, for tailoring a resume to a specific role.',
        'stack': [], 'live': None, 'repo': None,
        'internal': 'job_parse', 'screenshot': 'resume.png',
    },
]


def with_showcase(groups):
    """The portfolio groups with screenshots attached and ON_THIS_SITE appended
    to the last one. Copies, because the source lists are shared and cached."""
    shown = [
        (key, title, blurb, [
            {**p, 'screenshot': SCREENSHOTS.get(urlparse(p.get('live') or '').hostname)}
            for p in projects])
        for key, title, blurb, projects in groups]
    shown[-1][3].extend(ON_THIS_SITE)
    return shown
