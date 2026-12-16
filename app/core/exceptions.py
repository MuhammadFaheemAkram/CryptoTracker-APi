"""
Our own error types, and how EVERY error becomes an HTTP response.
(Carried over from FlagKit, which took it from TrackLite, RoamReady, DevJourney,
ConnectHub, Momentum, Evently and SpendWise.)

Services raise plain Python errors (they don't know about HTTP):

    raise NotFoundError("No coin with the id 'bitcoin2'.")

and every error the API returns has ONE shape:

    {"detail": "No coin with the id 'bitcoin2'.", "code": "NOT_FOUND", "requestId": "5f2c9a..."}

Validation errors add the list of bad fields:

    {"detail": "Some fields are invalid.", "code": "VALIDATION_ERROR",
     "errors": [{"field": "email", "location": "body", "message": "..."}], "requestId": "..."}

The codes (Phase 1; later phases add theirs here):
    VALIDATION_ERROR (422)  BUSINESS_RULE (422)  UNAUTHORIZED (401)  FORBIDDEN (403)
    NOT_FOUND (404)  METHOD_NOT_ALLOWED (405)  CONFLICT (409)  EMAIL_TAKEN (409)
    RATE_LIMITED (429, with Retry-After)  SERVER_BUSY (503)  INTERNAL_ERROR (500)
Phase 6A: WATCHLIST_FULL (422), NOT_IN_WATCHLIST (422)
Phase 6B: INSUFFICIENT_BALANCE (409), TRANSACTION_ID_TAKEN (409),
          FX_RATE_UNAVAILABLE (422), PORTFOLIO_FULL (422)
Phase 7A: ALERT_ID_TAKEN (409), ALERTS_FULL (422)

WHY SPECIFIC CODES? The phone shouldn't parse English text to know which
field to mark red. `code` is the contract; `detail` is for people.

From DevJourney's Phase 8 (found by fuzzing), kept from day one here:
  - the shape is DOCUMENTED in /openapi.json (app/api/openapi_errors.py);
  - text with a NUL character (\u0000) is a 422, not a 500: PostgreSQL's
    text type can't store it;
  - a 405 lists ALL the methods of that path in `Allow`.
"""

import logging
import re

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.routing import compile_path

from app.core.logging import request_id_var

logger = logging.getLogger(__name__)


class AppError(Exception):
    """Base class for every error we raise on purpose."""

    status_code = status.HTTP_400_BAD_REQUEST
    code = "BAD_REQUEST"
    # Extra HTTP response headers.
    headers: dict[str, str] | None = None

    def __init__(self, message: str, errors: list[dict] | None = None):
        super().__init__(message)
        self.message = message
        # An optional list of every problem found, in the same
        # {"field", "location", "message"} shape as validation errors.
        self.errors = errors


class UnauthorizedError(AppError):
    """401: "We don't know who you are"."""

    status_code = status.HTTP_401_UNAUTHORIZED
    code = "UNAUTHORIZED"
    headers = {"WWW-Authenticate": "Bearer"}


class ForbiddenError(AppError):
    """403: "We know who you are, but you're not allowed to do this"."""

    status_code = status.HTTP_403_FORBIDDEN
    code = "FORBIDDEN"


class BusinessRuleError(AppError):
    """422: well-formed JSON that breaks a rule needing the database to check."""

    status_code = status.HTTP_422_UNPROCESSABLE_CONTENT
    code = "BUSINESS_RULE"


class NotFoundError(AppError):
    """The requested item does not exist (or isn't visible to you) -> 404."""

    status_code = status.HTTP_404_NOT_FOUND
    code = "NOT_FOUND"


class ConflictError(AppError):
    """The request clashes with existing data -> 409."""

    status_code = status.HTTP_409_CONFLICT
    code = "CONFLICT"


class WatchlistFullError(BusinessRuleError):
    """Starring one more coin than settings.watchlist_max_items allows."""

    code = "WATCHLIST_FULL"


class NotInWatchlistError(BusinessRuleError):
    """A move relative to a coin that isn't in the watchlist ("put bitcoin after dogecoin", unstarred)."""

    code = "NOT_IN_WATCHLIST"


class InsufficientBalanceError(ConflictError):
    """
    A sale of more coins than were held at that moment, or a change (an edit,
    a delete, a back-dated sale) that would make an earlier moment negative.
    409: the request is fine, it clashes with the ledger as it stands.
    """

    code = "INSUFFICIENT_BALANCE"


class TransactionIdTakenError(ConflictError):
    """A create with an id that already names a DIFFERENT transaction (or a deleted one)."""

    code = "TRANSACTION_ID_TAKEN"


class FxRateUnavailableError(BusinessRuleError):
    """No exchange rate for that currency on that day yet (the worker hasn't loaded rates)."""

    code = "FX_RATE_UNAVAILABLE"


class PortfolioFullError(BusinessRuleError):
    """One transaction more than settings.portfolio_max_transactions allows."""

    code = "PORTFOLIO_FULL"


class AlertIdTakenError(ConflictError):
    """The id of a new alert names another alert (or different content: a retry must be identical)."""

    code = "ALERT_ID_TAKEN"


class AlertsFullError(BusinessRuleError):
    """The most alerts one person may have (settings.alerts_max_per_user)."""

    code = "ALERTS_FULL"


class EmailTakenError(ConflictError):
    """Sign-up with an email that already has an account."""

    code = "EMAIL_TAKEN"


class RateLimitedError(AppError):
    """
    429 Too Many Requests. `Retry-After` says how many seconds until
    the client may try again (app/core/rate_limit.py).
    """

    status_code = 429
    code = "RATE_LIMITED"

    def __init__(self, message: str, retry_after_seconds: int):
        super().__init__(message)
        self.headers = {"Retry-After": str(retry_after_seconds)}


# Codes for errors raised by FastAPI / Starlette themselves (unknown URL, wrong method).
CODES_BY_STATUS = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    422: "VALIDATION_ERROR",
}


def error_response(
    status_code: int,
    code: str,
    detail: str,
    headers: dict[str, str] | None = None,
    errors: list[dict] | None = None,
) -> JSONResponse:
    """Build the one error shape. Every handler below goes through here."""
    request_id = request_id_var.get()
    content: dict = {"detail": detail, "code": code}
    if errors is not None:
        content["errors"] = errors
    content["requestId"] = request_id

    all_headers = {"X-Request-ID": request_id}
    if headers:
        all_headers.update(headers)
    return JSONResponse(status_code=status_code, content=content, headers=all_headers)


def describe_validation_errors(error: RequestValidationError) -> list[dict]:
    """
    Pydantic's raw errors -> a short, safe list for clients.
    SECURITY: the raw error includes the `input` the client sent (it could be
    a password). We never send it back.
    """
    results = []
    for raw in error.errors():
        location = raw["loc"]
        field_parts = []
        for part in location[1:]:  # location[0] is "body" / "query" / "path" / "header"
            field_parts.append(str(part))
        message = raw["msg"]
        message = message.removeprefix("Value error, ")
        results.append(
            {
                "field": ".".join(field_parts) or None,
                "location": str(location[0]) if location else None,
                "message": message,
            }
        )
    return results


# PostgreSQL's "this text can't be stored": 22021 (invalid byte sequence, e.g.
# 0x00) and 22P05 (untranslatable character).
TEXT_ENCODING_SQLSTATES = {"22021", "22P05"}


def _driver_sqlstate(error: DBAPIError) -> str | None:
    """asyncpg's own exception (it has .sqlstate) is the __cause__ of SQLAlchemy's wrapper."""
    return getattr(getattr(error.orig, "__cause__", None), "sqlstate", None)


_path_methods: list[tuple[re.Pattern, set[str]]] | None = None


def allowed_methods(request: Request) -> list[str]:
    """
    Every method some route accepts for this path (for the Allow header of a
    405). Read from the app's OpenAPI schema: the public, stable list of
    "path template -> methods" (FastAPI's router internals change between
    versions). Built once, on the first 405.
    """
    global _path_methods
    if _path_methods is None:
        _path_methods = []
        for template, operations in request.app.openapi()["paths"].items():
            regex, _, _ = compile_path(template)
            methods = {method.upper() for method in operations}
            if "GET" in methods:
                methods.add("HEAD")  # Starlette answers HEAD for every GET
            _path_methods.append((regex, methods))
    allowed = set()
    for regex, methods in _path_methods:
        if regex.match(request.url.path):
            allowed.update(methods)
    return sorted(allowed)


def register_exception_handlers(app: FastAPI) -> None:
    """Attach the handlers to the app (called once from main.py)."""

    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, error: AppError) -> JSONResponse:
        return error_response(error.status_code, error.code, error.message, headers=error.headers, errors=error.errors)

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
        return error_response(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "VALIDATION_ERROR",
            "Some fields are invalid.",
            errors=describe_validation_errors(error),
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_error(request: Request, error: StarletteHTTPException) -> JSONResponse:
        code = CODES_BY_STATUS.get(error.status_code, "HTTP_ERROR")
        headers = dict(error.headers or {})
        if error.status_code == status.HTTP_405_METHOD_NOT_ALLOWED:
            # Starlette fills Allow from the FIRST route matching the path;
            # GET /me and PATCH /me are two routes, so it said "Allow: GET".
            headers["Allow"] = ", ".join(allowed_methods(request))
        return error_response(error.status_code, code, str(error.detail), headers=headers)

    @app.exception_handler(IntegrityError)
    async def handle_integrity_error(request: Request, error: IntegrityError) -> JSONResponse:
        # Safety net: the DATABASE rejected the write (unique / foreign key / check rule).
        logger.warning("Database constraint rejected a write: %s", error.orig)
        return error_response(status.HTTP_409_CONFLICT, "CONFLICT", "The request conflicts with existing data.")

    @app.exception_handler(DBAPIError)
    async def handle_database_error(request: Request, error: DBAPIError) -> JSONResponse:
        if getattr(error.orig, "sqlstate", None) in TEXT_ENCODING_SQLSTATES or _driver_sqlstate(error) in TEXT_ENCODING_SQLSTATES:
            return error_response(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                "VALIDATION_ERROR",
                "Text can't contain the NUL character (\\u0000).",
            )
        # Anything else is a bug: same answer as the catch-all below.
        logger.exception("Database error on %s %s", request.method, request.url.path)
        return error_response(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "Something went wrong on our side. Please try again later.",
        )

    @app.exception_handler(PoolTimeoutError)
    async def handle_pool_timeout(request: Request, error: PoolTimeoutError) -> JSONResponse:
        """
        Every database connection stayed busy for `pool_timeout` seconds, so
        this request gave up waiting. The server is overloaded right now:
        503 (the client may retry) + Retry-After (how soon).
        """
        logger.warning("No free database connection within the pool timeout")
        return error_response(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "SERVER_BUSY",
            "The server is busy. Please try again in a moment.",
            headers={"Retry-After": "2"},
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, error: Exception) -> JSONResponse:
        """A BUG: log the traceback for us, send the client nothing internal."""
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        return error_response(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "Something went wrong on our side. Please try again later.",
        )
