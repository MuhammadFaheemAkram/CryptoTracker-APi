"""
DOCUMENTING THE ERRORS in /openapi.json (from DevJourney's Phase 8, via FlagKit).

    @router.post("/register", responses=errors(409, 429))
    api_router.include_router(me.router, responses=errors(401, 403, 422))

FastAPI documents only the success and, for endpoints with parameters, a
422 in ITS default shape. In DevJourney, Schemathesis found 45
status codes the API returns but didn't declare (404 for an unknown id, 401
without a token, ...), and 38 error bodies that didn't match
the documented 422. The schema is a contract the apps' generated code
trusts, so every error a route can return is listed here, with the real body.

Router-level sets go in app/api/router.py (what every route of a group can
return); route-level ones next to the route (what only it returns).
"""

from typing import Any

from app.schemas.errors import ErrorResponse

DESCRIPTIONS = {
    400: "The body isn't readable (not valid JSON, not UTF-8).",
    401: "Missing, invalid or expired access token, or a wrong login (`UNAUTHORIZED`).",
    403: "The account is disabled (`FORBIDDEN`).",
    404: "No such item (`NOT_FOUND`).",
    409: "Conflicts with the current state (`CONFLICT`, `EMAIL_TAKEN`).",
    422: "Invalid input (`VALIDATION_ERROR`, with `errors`) or a rule refused it (`BUSINESS_RULE` and specific codes).",
    429: "Too many requests: wait `Retry-After` seconds (`RATE_LIMITED`).",
}


def errors(*status_codes: int) -> dict[int | str, dict[str, Any]]:
    """`responses=` for FastAPI: each code with the ErrorResponse model and what it means."""
    documented: dict[int | str, dict[str, Any]] = {}
    for status_code in status_codes:
        documented[status_code] = {"model": ErrorResponse, "description": DESCRIPTIONS[status_code]}
    return documented
