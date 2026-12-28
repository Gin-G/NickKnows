bind = "0.0.0.0:8000"

# One process with threads: the API caches live in process memory, and a second
# worker would add ~350 MB against the pod's 1 Gi limit.
workers = 1
threads = 8
timeout = 120  # the "Update data" pages fetch and plot while the visitor waits

# Traefik is the only thing in front of this. Trusting its X-Forwarded-Proto
# makes request.url (og:url) come out as https.
forwarded_allow_ips = "*"

# Cloudflare puts the visitor's address in Cf-Connecting-Ip; the peer address is
# always Traefik.
accesslog = "-"
access_log_format = '%({cf-connecting-ip}i)s %(t)s "%(r)s" %(s)s %(b)s %(M)sms "%(a)s"'


def post_worker_init(worker):
    from nickknows.nfl import warm
    from nickknows.nfl.views import _current_nfl_season
    warm.start(_current_nfl_season)
