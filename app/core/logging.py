"""
Logging setup (carried over from FlagKit; SpendWise Phase 7 first wrote it).
Phase 8 adds the OpenTelemetry trace id to each line, as in FlagKit.

Every log line carries the REQUEST ID:

    2026-12-13 10:40:01 INFO  [5f2c9a...] app.requests: GET /v1/market/coins 200 4.1ms

Two formats, chosen with LOG_JSON:
  - text (default, for your terminal): easy to read
  - JSON (for servers / Docker): one JSON object per line, which log tools
    (CloudWatch, Datadog, Loki, ...) can search by field:
        {"time": "...", "level": "INFO", "message": "GET /v1/market/coins 200 4.1ms",
         "request_id": "5f2c9a...", "method": "GET", "path": "/v1/market/coins", "status": 200, ...}

HOW THE REQUEST ID REACHES EVERY LOG LINE
-----------------------------------------
The middleware stores it in a ContextVar: a variable that has its own value
per request, even with many requests running at once. RequestIdFilter copies
it onto every log record.

WHY A ContextVar AND NOT A GLOBAL OR A THREAD-LOCAL (async!)
In SpendWise each request had its own thread, so a thread-local would almost
have worked. In an async app, hundreds of requests share ONE thread, taking
turns at every `await`. A thread-local would be shared by all of them, and
request A's log lines would show request B's id. A ContextVar belongs to the
asyncio TASK: every task starts with its own copy of the context, so each
request sees only its own value, even on one thread.
(Kotlin: like a CoroutineContext element, which follows the coroutine and
not the thread.)

Android analogy: Timber with a custom Tree that adds a tag to every line, or
an OkHttp interceptor that adds an id header to every call.

NEVER LOG: passwords, tokens (the Authorization header), full request bodies
(from Phase 6 a body is someone's portfolio: what they own is private).
"""

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime

from app.core.tracing import current_trace_id



# "-" when there's no request (startup, the background scheduler).
request_id_var: ContextVar[str] = ContextVar("request_id", default="-")

# Attributes every LogRecord has. Anything else was passed with extra={...}
# and is added to the JSON as its own field.
STANDARD_RECORD_FIELDS = set(logging.makeLogRecord({}).__dict__) | {"message", "asctime", "request_id"}


class RequestIdFilter(logging.Filter):
    """Adds `record.request_id` to every log record (a filter can also modify)."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_var.get()
        # Phase 8: inside a KEPT trace, its id too (the JSON line gets a
        # "trace_id" field: from a log line to its picture in Jaeger).
        trace_id = current_trace_id()
        if trace_id is not None:
            record.trace_id = trace_id
        return True  # True = keep the record


class JsonFormatter(logging.Formatter):
    """One JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "request_id": getattr(record, "request_id", "-"),
        }
        for key, value in record.__dict__.items():
            if key not in STANDARD_RECORD_FIELDS:
                entry[key] = value
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


TEXT_FORMAT = "%(asctime)s %(levelname)-5s [%(request_id)s] %(name)s: %(message)s"


def setup_logging(level: str = "INFO", json_format: bool = False) -> None:
    """Configure the ROOT logger once; every `logging.getLogger(__name__)` uses it."""
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(RequestIdFilter())
    if json_format:
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(TEXT_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))

    root = logging.getLogger()
    root.handlers = [handler]  # replace, don't add: calling this twice mustn't double every line
    root.setLevel(level)

    # Uvicorn writes its own access line for every request; ours (from the
    # middleware) has the request id and timing, so silence the duplicate.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
