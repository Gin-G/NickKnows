from flask import Flask
from flask.templating import render_template
import os

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get('FLASK_SECRET')
# In-cluster Service DNS by default; the public hostname is behind a
# Cloudflare bot-challenge that 403s server-to-server requests. Override
# via env for local dev.
app.config["NFL_API_URL"] = os.environ.get(
    'NFL_API_URL', 'http://nfl-api.nfl-api.svc.cluster.local:8000'
)


# Stylesheets are cached for hours by Cloudflare and browsers. Stamp their URLs
# with the file's mtime so a deploy's CSS is picked up with its HTML.
@app.url_defaults
def version_stylesheets(endpoint, values):
    filename = values.get('filename') or ''
    if endpoint == 'static' and filename.endswith('.css'):
        try:
            values['v'] = int(os.path.getmtime(os.path.join(app.static_folder, filename)))
        except OSError:
            pass


# Error pages render through base.html so they carry the site chrome and the
# Google tag; Flask's built-in error pages are bare HTML with neither.
@app.errorhandler(404)
def page_not_found(error):
    return render_template('404.html'), 404


@app.errorhandler(500)
def internal_server_error(error):
    return render_template('500.html'), 500


from nickknows.main import views
from nickknows.nfl import views
from nickknows.fahrtbags import views
from nickknows.hydrow import views
