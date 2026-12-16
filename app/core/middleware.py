"""
Request middleware (carried over from FlagKit): runs around EVERY request.

    request in  -> pick a request id -> call the endpoint -> add X-Request-ID
                   to the response -> log one line: method, path, status, time

The REQUEST ID ties everything about one request together: the log lines
it produced, and the error the app received. When a user reports "my
portfolio didn't load", the app can show or send the X-Request-ID from the
response, and you can find exactly that request in the logs.

If the client sends its own X-Request-ID, we keep it (letters, digits,
- _ . only; max 64), so the same id appears on both sides.

A PLAIN ASGI MIDDLEWARE, not `app.middleware("http")` (FlagKit's Phase 5
lesson): that decorator builds Starlette's BaseHTTPMiddleware, which runs
the endpoint in an extra task and copies every response body through an
extra stream. Harmless for a 2 ms request; costly for connections that stay
open for an hour, which is exactly what Phase 4's WebSockets are. This one
only watches the messages going out. (WebSocket connections pass straight
through: scope type "websocket". Phase 4 logs them itself.)

Android analogy: an OkHttp Interceptor, but on the server side.
"""

import logging
import re
import time
import uuid

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.logging import request_id_var
from app.core.metrics import HTTP_REQUESTS
from app.core.tracing import current_trace_id

REQUEST_ID_HEADER = "X-Request-ID"
TRACE_ID_HEADER = "X-Trace-Id"  # Phase 8
VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

logger = logging.getLogger("app.requests")


def choose_request_id(incoming: str | None) -> str:
    if incoming is not None and VALID_REQUEST_ID.fullmatch(incoming):
        return incoming
    return uuid.uuid4().hex


class RequestContextMiddleware:
    """Wraps every HTTP request: request id in, X-Request-ID out, one log line."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = choose_request_id(Headers(scope=scope).get(REQUEST_ID_HEADER))
        request_id_var.set(request_id)
        started = time.perf_counter()
        method = scope["method"]
        # The path only, never the query string: it can contain search text or
        # other personal data. (And never headers: Authorization holds a token.)
        path = scope["path"]
        status_code = 500

        async def send_with_headers(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                headers = MutableHeaders(scope=message)
                headers[REQUEST_ID_HEADER] = request_id
                # Phase 8: the trace's id, only when Jaeger will have it (a
                # sampled trace): paste it in Jaeger's search box.
                trace_id = current_trace_id()
                if trace_id is not None:
                    headers[TRACE_ID_HEADER] = trace_id
                add_cache_header(path, headers)
            await send(message)

        try:
            await self.app(scope, receive, send_with_headers)
        except Exception:
            # An unexpected error: the 500 handler (app/core/exceptions.py)
            # logs the traceback and builds the response. Just log the line here.
            log_request(method, path, 500, started)
            observe_request(scope, method, 500, started)
            raise
        log_request(method, path, status_code, started)
        observe_request(scope, method, status_code, started)


def route_template(scope: Scope) -> str:
    """
    The matched route's template with its prefix: "/v1/me/alerts/{alert_id}".

    FastAPI 0.165 includes routers lazily: scope["route"] is the route as its
    router declared it ("/me/alerts/{alert_id}"), without the "/v1" it was
    included under. Our prefixes are plain words, so the prefix is the
    request path's first segments: as many as the path has beyond the
    template's own. (No route here uses {x:path}, which would break this:
    tests/test_metrics.py checks the labels.)
    """
    route = scope.get("route")
    declared = getattr(route, "path", None)
    if not declared:
        return "unmatched"
    actual = scope["path"].rstrip("/").split("/")
    own = declared.rstrip("/").split("/")
    extra = len(actual) - len(own)
    if extra <= 0:
        return declared
    prefix = "/".join(actual[:extra + 1])  # actual[0] is "" (the leading slash): ["", "v1"] -> "/v1"
    return prefix + declared


def observe_request(scope: Scope, method: str, status_code: int, started: float) -> None:
    """
    Phase 8: the request's time in ct_http_request_seconds, labelled by the
    ROUTE TEMPLATE ("/v1/me/alerts/{alert_id}"), never the path: one label
    value per alert id would grow Prometheus without limit (and name ids).
    A path no route matched is "unmatched" (scanners hitting /wp-login.php).
    """
    template = route_template(scope)
    if template == "/metrics":
        return  # Prometheus's own scrapes, every 5 s: not traffic
    HTTP_REQUESTS.labels(method, template, str(status_code)).observe(time.perf_counter() - started)


# WHO MAY KEEP A COPY OF AN ANSWER?
#   /v1/me..., /v1/auth...   a person's account, tokens, (Phase 6) portfolio:
#                            PRIVATE, nobody may store it (rule below)
#   /v1/market/...           the same for everyone: the route itself says
#                            `public, max-age=5` (app/api/routes/market.py)
#   anything else            (errors on unknown paths, /health) no header
# A new private route under /v1/me is covered automatically; that is the point
# of deciding it here, once, by prefix.
PRIVATE_SECTIONS = ("/v1/me", "/v1/auth")


def is_private(path: str) -> bool:
    """/v1/me and /v1/me/watchlist yes; a made-up /v1/meteor no (whole path segments only)."""
    for section in PRIVATE_SECTIONS:
        if path == section or path.startswith(section + "/"):
            return True
    return False


def add_cache_header(path: str, headers: MutableHeaders) -> None:
    """
    PRIVATE ANSWERS MUST NEVER BE CACHED BY ANYONE ELSE.
    If a proxy cached GET /v1/me, the next person could get Sara's account.
    `private, no-store` forbids shared caches from keeping it (and the
    phone's own HTTP cache too). Errors on these paths get it as well.
    """
    if is_private(path):
        headers["Cache-Control"] = "private, no-store"


def log_request(method: str, path: str, status_code: int, started: float) -> None:
    duration_ms = round((time.perf_counter() - started) * 1000, 1)
    logger.info(
        "%s %s %s %sms",
        method,
        path,
        status_code,
        duration_ms,
        extra={"method": method, "path": path, "status": status_code, "duration_ms": duration_ms},
    )
