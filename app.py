"""Weather Data API — application factory.

A read-only JSON API over the two weather datasets on this host, replacing the
pair of Heroku services that previously served them.

Runs under gunicorn behind nginx, exactly like the two websites on this box, so
there is one server stack to operate rather than three. Everything
request-scoped (request id, timing, access log) is set up here; the SQL lives in
datasets.py and the HTTP shaping in routes.py.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import sys
import time
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal

from dotenv import load_dotenv
from flask import Flask, Response, g, jsonify, request, send_from_directory
from markupsafe import escape
from flask.json.provider import DefaultJSONProvider
from werkzeug.middleware.proxy_fix import ProxyFix

import errors
from datasets import DATASETS
from db import Database

load_dotenv()

REQUEST_ID_HEADER = "X-Request-Id"


class IsoJSONProvider(DefaultJSONProvider):
    """Serialize dates as ISO 8601.

    Flask's default renders a datetime as an RFC 822 HTTP date
    ("Mon, 15 Jan 2024 00:54:00 GMT"), which is right for headers and wrong for
    a JSON API — callers expect "2024-01-15T00:54:00" and every language's date
    parser accepts it without a custom format string.

    The columns are `timestamp without time zone` holding UTC, so a "Z" suffix
    is added to say so explicitly rather than leaving the zone ambiguous.
    """

    @staticmethod
    def default(o):
        if isinstance(o, datetime):
            return o.isoformat() + ("" if o.tzinfo else "Z")
        if isinstance(o, date):
            return o.isoformat()
        if isinstance(o, Decimal):
            # Numeric columns would otherwise raise. float is right here: these
            # are physical measurements, not money.
            return float(o)
        return DefaultJSONProvider.default(o)


def _conninfo(prefix: str, database: str) -> str:
    """Build a libpq conninfo string for one database.

    Per-database URL first (e.g. DATABASE_URL_WEATHERDATA), then a shared host
    with the database name substituted. Keeping the password out of the app's
    own vocabulary — it only ever appears in the env file — is why this returns a
    conninfo string rather than components.
    """
    specific = os.getenv(f"DATABASE_URL_{prefix}")
    if specific:
        return specific
    host = os.getenv("PG_HOST", "127.0.0.1")
    port = os.getenv("PG_PORT", "5432")
    user = os.getenv("PG_USER", "api_ro")
    password = os.getenv("PG_PASSWORD", "")
    parts = [f"host={host}", f"port={port}", f"dbname={database}", f"user={user}"]
    if password:
        parts.append(f"password={password}")
    # Fail a connection attempt quickly rather than tying up a worker.
    parts.append("connect_timeout=5")
    return " ".join(parts)


def _configure_logging(app: Flask) -> None:
    """One JSON object per line on stdout, which journald captures.

    Structured because these lines are read by grep and jq during an incident;
    a request id that cannot be searched for is not much use.
    """
    class JsonFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord) -> str:
            payload = {
                "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "level": record.levelname,
                "logger": record.name,
                "msg": record.getMessage(),
            }
            for key in ("request_id", "method", "path", "status", "duration_ms", "remote"):
                if (value := getattr(record, key, None)) is not None:
                    payload[key] = value
            if record.exc_info:
                payload["exc"] = self.formatException(record.exc_info)
            return json.dumps(payload, ensure_ascii=False)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(app.config["LOG_LEVEL"])
    # gunicorn installs its own handlers; replace them so every line is JSON.
    for name in ("gunicorn.error", "gunicorn.access", "werkzeug"):
        gl = logging.getLogger(name)
        gl.handlers = [handler]
        gl.propagate = False


def create_app(config: dict | None = None) -> Flask:
    app = Flask(__name__)
    app.json = IsoJSONProvider(app)
    # Compact separators: these payloads are up to 1000 records, and nginx gzips
    # them anyway — the pretty-printing Flask does by default is pure bytes.
    app.json.compact = True

    app.config.update(
        LOG_LEVEL=os.getenv("LOG_LEVEL", "INFO").upper(),
        # Cache lifetimes. Historical observations never change once ingested;
        # forecasts are refreshed hourly, so a long TTL would serve stale data.
        CACHE_HISTORICAL=int(os.getenv("CACHE_HISTORICAL", "3600")),
        CACHE_FORECAST=int(os.getenv("CACHE_FORECAST", "300")),
        # /dates over the whole 8M-row table is a full grouping; default to a
        # window and let a caller widen it on purpose.
        DEFAULT_DATE_WINDOW_DAYS=int(os.getenv("DEFAULT_DATE_WINDOW_DAYS", "60")),
        STATEMENT_TIMEOUT_MS=int(os.getenv("STATEMENT_TIMEOUT_MS", "8000")),
        # Connections are per worker, per database. Total steady-state usage is
        # GUNICORN_WORKERS x databases x POOL_MAX_SIZE = 2 x 2 x 2 = 8, which must
        # stay under api_ro's CONNECTION LIMIT (20, leaving headroom for the brief
        # overlap while old and new workers coexist during a restart). Defaulting
        # this to 4 would exceed the limit and fail only under load.
        POOL_MAX_SIZE=int(os.getenv("POOL_MAX_SIZE", "2")),
        JSON_SORT_KEYS=False,
        # No trailing-slash redirects: /v1/historical/stations/ should 404
        # rather than 308 to a different URL, so clients don't depend on it.
        STRICT_SLASHES=False,
    )
    if config:
        app.config.update(config)

    app.url_map.strict_slashes = False
    _configure_logging(app)

    # One proxy hop: nginx. Without this, rate limiting and the access log see
    # the proxy's address instead of the caller's.
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

    # One pool per distinct database named by a dataset.
    app.extensions["databases"] = {
        name: Database(
            name,
            _conninfo(name.upper(), name),
            statement_timeout_ms=app.config["STATEMENT_TIMEOUT_MS"],
            max_size=app.config["POOL_MAX_SIZE"],
        )
        for name in {d.database for d in DATASETS.values()}
    }

    _register_request_lifecycle(app)
    errors.register(app)

    from routes import bp

    app.register_blueprint(bp)
    _register_meta_routes(app)
    return app


def _register_request_lifecycle(app: Flask) -> None:
    @app.before_request
    def _start():
        # Honour an inbound request id so a trace survives across hops, but cap
        # its length and character set — it is echoed into responses and logs.
        inbound = (request.headers.get(REQUEST_ID_HEADER) or "")[:64]
        g.request_id = inbound if inbound.replace("-", "").isalnum() else uuid.uuid4().hex
        g.started = time.perf_counter()

    @app.after_request
    def _finish(response: Response) -> Response:
        duration_ms = round((time.perf_counter() - getattr(g, "started", time.perf_counter())) * 1000, 2)
        response.headers[REQUEST_ID_HEADER] = getattr(g, "request_id", "")
        response.headers["X-Response-Time-Ms"] = str(duration_ms)

        # A public read-only API: allow browser clients from anywhere. Safe
        # because there are no cookies, no credentials and no mutating verbs.
        response.headers.setdefault("Access-Control-Allow-Origin", "*")
        response.headers.setdefault("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
        response.headers.setdefault("Access-Control-Allow-Headers", "Content-Type, If-None-Match")
        response.headers.setdefault("Access-Control-Expose-Headers",
                                    f"ETag, {REQUEST_ID_HEADER}, X-Response-Time-Ms, Retry-After")
        response.headers.setdefault("Access-Control-Max-Age", "86400")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        if response.mimetype == "text/html":
            response.headers.setdefault("Content-Security-Policy", _HTML_CSP)

        app.logger.info(
            "request",
            extra={
                "request_id": getattr(g, "request_id", None),
                "method": request.method,
                "path": request.full_path.rstrip("?"),
                "status": response.status_code,
                "duration_ms": duration_ms,
                "remote": request.remote_addr,
            },
        )
        return response


def _register_meta_routes(app: Flask) -> None:
    import swagger_ui_bundle

    @app.get("/")
    def index():
        """A JSON index. An API root should describe itself, not 404."""
        return jsonify(
            service="weather-data-api",
            version="1.0.0",
            documentation=f"{request.host_url.rstrip('/')}/docs",
            openapi=f"{request.host_url.rstrip('/')}/openapi.json",
            problems=f"{request.host_url.rstrip('/')}/problems",
            datasets={
                key: {
                    "title": d.title,
                    "description": d.description,
                    "endpoints": [
                        f"/v1/{key}/stations",
                        f"/v1/{key}/dates",
                        f"/v1/{key}/observations",
                        f"/v1/{key}/observations/station/{{station_id}}",
                        f"/v1/{key}/observations/date/{{date_str}}",
                    ],
                }
                for key, d in DATASETS.items()
            },
            operations=["/health", "/ready"],
        )

    @app.get("/openapi.json")
    def openapi():
        import spec

        return jsonify(spec.build(request.host_url.rstrip("/")))

    @app.get("/docs")
    def docs():
        """Swagger UI, served from the vendored bundle.

        Local files rather than a CDN, so the docs work regardless of outbound
        network and add no third-party dependency to a page describing a
        public API.
        """
        return Response(_DOCS_HTML, mimetype="text/html")

    @app.get("/problems")
    def problems_index():
        """Human-readable index of every problem `type` URI this API emits.

        HTML, not JSON, and deliberately absent from /openapi.json: these are
        the documentation pages RFC 9457 says a problem type URI should resolve
        to, not API operations.
        """
        rows = "".join(
            f'<li><a href="/problems/{slug}"><code>{slug}</code></a> — '
            f"{status} {escape(title)}</li>"
            for slug, (status, title, _desc) in errors.PROBLEMS.items()
        )
        body = (
            "<h1>Problem types</h1>"
            "<p>Every error from this API is an RFC 9457 problem-details object "
            "(<code>application/problem+json</code>) whose <code>type</code> is one "
            "of these URIs.</p>"
            f"<ul>{rows}</ul>"
        )
        return _problem_page("Problem types", body)

    @app.get("/problems/<slug>")
    def problem_type(slug: str):
        entry = errors.PROBLEMS.get(slug)
        if entry is None:
            raise errors.NotFound(f"No problem type {slug!r}. See /problems for the list.")
        status, title, desc = entry
        body = (
            '<p class="crumbs"><a href="/problems">Problem types</a></p>'
            f"<h1>{escape(title)}</h1>"
            f"<p><strong>HTTP {status}</strong> · <code>type</code>: "
            f"<code>{errors.PROBLEM_BASE}/{slug}</code></p>"
            f"<p>{escape(desc)}</p>"
            "<p>Every problem body carries <code>title</code>, <code>status</code>, "
            "<code>instance</code> (the request path) and usually <code>detail</code> "
            "and <code>request_id</code>.</p>"
        )
        return _problem_page(title, body)

    @app.get("/docs/<path:filename>")
    def docs_asset(filename: str):
        return send_from_directory(str(swagger_ui_bundle.swagger_ui_path), filename)

    @app.get("/health")
    def health():
        """Liveness only — deliberately never touches Postgres, so a monitor can
        tell 'API down' apart from 'database down'."""
        return jsonify(status="ok", service="weather-data-api")

    @app.get("/ready")
    def ready():
        """Readiness, per dataset.

        Degraded rather than down when only one dataset is unreachable: the
        other's endpoints still serve correctly, and taking the whole API out of
        rotation for a partial fault would be self-inflicted downtime.
        """
        databases = app.extensions["databases"]
        checks = {}
        for name, database in databases.items():
            ok, err = database.healthy()
            checks[name] = {"ok": ok, **({"error": err} if err else {})}

        healthy = sum(1 for c in checks.values() if c["ok"])
        if healthy == len(checks):
            status, code = "ok", 200
        elif healthy:
            status, code = "degraded", 200
        else:
            status, code = "unavailable", 503

        response = jsonify(status=status, databases=checks)
        response.status_code = code
        # A readiness probe must never be cached.
        response.headers["Cache-Control"] = "no-store"
        if code == 503:
            response.headers["Retry-After"] = "30"
        return response


# --------------------------------------------------------------------------- #
# The cross-site footer
# --------------------------------------------------------------------------- #
#
# Swagger UI ends at the last endpoint and offers nothing after it -- no way
# back to the site this API belongs to, no way across to the other services on
# the box. This is the same property row every other surface here puts at
# the bottom of the page.
#
# Keep in step with prosite_flask/content.py SITES -- that is the canonical copy
# and its comment names all seven. ../check-footer-nav.sh diffs them and exits
# non-zero when they disagree.
#
# `/docs` is relative because it is this service. Every entry opens in the same
# tab: /docs is a browsing page with nothing in memory to lose, so the estate
# link policy (2026-10-13) gives it no new-tab links. The exception is the
# games (2026-10-25, sudoku 2026-10-28, poker 2026-11-27, backgammon 2026-12-14;
# _NEW_TAB_KEYS), which
# open a new tab on every site, with the
# cue: a visible arrow and "(opens in a new tab)" in the aria-label.
_SITES = [
    ("www", "Main site", "https://www.dustincremascoli.com/"),
    ("viz", "Data Viz", "https://www.dustincremascoli.com/visualizations"),
    ("sql", "Ask Weather", "https://sql.dustincremascoli.com/"),
    ("api", "Weather API", "/docs"),
    ("pbp", "Ask Football", "https://pbp.dustincremascoli.com/"),
    ("plays", "Play Explorer", "https://pbp.dustincremascoli.com/plays/"),
    ("typing", "PromptPace", "https://typing.dustincremascoli.com/"),
    ("recipes", "Recipes", "https://recipes.dustincremascoli.com/"),
    # The three games joined the row 2026-10-25.
    ("mahjong", "Mahjong Solitaire", "https://mahjong.dustincremascoli.com/"),
    ("dtiles", "D-Tiles", "https://dtiles.dustincremascoli.com/"),
    ("solitaire", "Solitaire", "https://solitaire.dustincremascoli.com/"),
    ("sudoku", "Sudoku", "https://sudoku.dustincremascoli.com/"),
    ("poker", "Video Poker", "https://poker.dustincremascoli.com/"),
    ("backgammon", "Backgammon", "https://backgammon.dustincremascoli.com/"),
]

# Entries that open in a new tab. A set beside the list rather than a fourth
# tuple field: check-footer-nav.sh reads each row's last two fields as label, href.
_NEW_TAB_KEYS = {"mahjong", "dtiles", "solitaire", "sudoku", "poker", "backgammon"}

_SITES_CURRENT = "api"

_SITES_LABEL = "Everything here"


def _footer_items(here: str) -> str:
    """The row's <li>s, as rendered on the page at path `here`.

    This service's own entry carries aria-current="page" on /docs, where that is
    literally true, and aria-current="true" ("this site") on any other page here.
    """
    out = []
    for i, (key, label, href) in enumerate(_SITES):
        mark = ""
        if key == _SITES_CURRENT:
            mark = f' aria-current="{"page" if href == here else "true"}"'
        # The separator sits inside the <li>; a bare <span> child of a <ul> is
        # invalid and the parser lifts it out of the list.
        sep = "" if i == len(_SITES) - 1 else '<span class="sep" aria-hidden="true">·</span>'
        if key in _NEW_TAB_KEYS:
            out.append(
                f'<li><a href="{href}" target="_blank" rel="noopener" '
                f'aria-label="{label} (opens in a new tab)">{label}'
                f' <span aria-hidden="true">↗</span></a>{sep}</li>'
            )
            continue
        out.append(f'<li><a href="{href}"{mark}>{label}</a>{sep}</li>')
    return "".join(out)


def _footer_html(here: str) -> str:
    return f"""
  <footer class="site-footer">
    <nav aria-label="Site">
      <p class="footer-nav-label">{_SITES_LABEL}</p>
      <ul>{_footer_items(here)}</ul>
    </nav>
    <p class="credit">Produced with the help of Claude Code.</p>
  </footer>
"""


# Swagger UI ships its own stylesheet and nothing of ours, so the footer carries
# its own rules. Scoped under .site-footer so none of it can reach the API
# reference above it.
_FOOTER_CSS = """
    .site-footer {
      max-width: 1460px; margin: 0 auto; padding: 1.6rem 20px 2.4rem;
      border-top: 1px solid #e2e8f0;
      font: 400 1rem/1.6 ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
    }
    .site-footer .footer-nav-label {
      margin: 0 0 .45rem; font-size: .68rem; font-weight: 650;
      letter-spacing: .08em; text-transform: uppercase; color: #7d8894;
    }
    .site-footer ul {
      list-style: none; margin: 0; padding: 0;
      display: flex; flex-wrap: wrap; gap: .2rem .3rem; font-size: .9rem;
    }
    .site-footer a { color: #0b6bcb; text-decoration: none; font-weight: 550; }
    .site-footer a:hover { text-decoration: underline; }
    .site-footer a[aria-current] { color: #7d8894; font-weight: 650; }
    .site-footer .sep { color: #cbd5e1; margin: 0 .4rem; }
    .site-footer .credit { margin: .9rem 0 0; font-size: .78rem; color: #7d8894; }
"""


# One constant rather than inline in the f-string below, so its hash can be taken
# for the Content-Security-Policy (see _HTML_CSP).
_PROBLEM_CSS = """
    body { margin: 0; background: #fafafa; color: #1f2933; }
    main {
      max-width: 760px; margin: 0 auto; padding: 2.4rem 20px 2rem;
      font: 400 1rem/1.6 ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
    }
    main a { color: #0b6bcb; }
    main code { font-size: .92em; background: #eef2f6; padding: .05em .3em; border-radius: 4px; }
    main li { margin: .3rem 0; }
    .crumbs { margin: 0; font-size: .9rem; }
""" + _FOOTER_CSS


def _problem_page(title: str, body: str) -> Response:
    """A small static page for /problems: the docs' look, the estate footer."""
    html = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>{escape(title)} — Weather Data API</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <style>{_PROBLEM_CSS}</style>
</head>
<body>
  <main>
    {body}
    <p><a href="/docs">API reference</a></p>
  </main>
{_footer_html(request.path)}
</body>
</html>
"""
    resp = Response(html, mimetype="text/html")
    # Static per deploy; let nginx's cache and browsers keep it a day.
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp

_DOCS_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Weather Data API — Reference</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="stylesheet" href="/docs/swagger-ui.css">
  <style>
    body { margin: 0; background: #fafafa; }
    .topbar { display: none; }
    /* Swagger UI mounts after /openapi.json loads. Without a reserved height the
       footer paints at the top of an empty page and is then pushed off screen,
       which scored CLS 0.98 on mobile (Lighthouse, 2026-10-27). */
    #swagger-ui { min-height: 100vh; }
<!--FOOTER_CSS-->
  </style>
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="/docs/swagger-ui-bundle.js"></script>
  <script src="/docs/swagger-ui-standalone-preset.js"></script>
  <script>
    window.ui = SwaggerUIBundle({
      url: "/openapi.json",
      dom_id: "#swagger-ui",
      deepLinking: true,
      tryItOutEnabled: true,
      defaultModelsExpandDepth: -1,
      // The default posts our spec URL to validator.swagger.io on every load.
      validatorUrl: null,
      presets: [SwaggerUIBundle.presets.apis, SwaggerUIStandalonePreset],
      layout: "StandaloneLayout"
    });
  </script>
<!--SITE_FOOTER-->
</body>
</html>
"""

_DOCS_HTML = _DOCS_HTML.replace("<!--FOOTER_CSS-->", _FOOTER_CSS).replace(
    "<!--SITE_FOOTER-->", _footer_html("/docs")
)


def _csp_hash(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


def _inline_blocks(html: str, tag: str) -> list[str]:
    """The bodies of a page's inline <script> or <style> elements."""
    return re.findall(rf"<{tag}(?![^>]*\bsrc=)[^>]*>(.*?)</{tag}>", html, re.S)


# Content-Security-Policy for the HTML pages, /docs and /problems (2026-10-28).
# Their only inline script and styles are the fixed blocks in _DOCS_HTML and
# _PROBLEM_CSS, allowed by hash. The hashes are taken here from those constants,
# never from a response, so nothing that reached a page any other way is allowed.
_HTML_CSP = "; ".join([
    "default-src 'self'",
    "script-src 'self' " + " ".join(_csp_hash(b) for b in _inline_blocks(_DOCS_HTML, "script")),
    "style-src 'self' " + " ".join(
        _csp_hash(b) for b in [*_inline_blocks(_DOCS_HTML, "style"), _PROBLEM_CSS]),
    "img-src 'self' data:",
    "font-src 'self'",
    "connect-src 'self'",
    "frame-ancestors 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "object-src 'none'",
])


app = create_app()

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.getenv("PORT", "5100")), debug=True)
