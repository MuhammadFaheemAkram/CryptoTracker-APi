"""
Collects the routers. main.py mounts them all under /v1:

    /v1/auth/...     sign up, log in, refresh, log out
    /v1/me           your account (login required)
    /v1/market/...   the public market (no login)
    /v1/me/watchlist, /v1/me/settings   your data (Phase 6A, login required)
    /v1/fx           exchange rates (Phase 6A, no login)
    /v1/me/portfolio/...   your ledger, positions and value history (Phase 6B, login required)
    /v1/me/alerts, /v1/me/notifications   price alerts and what they said (Phase 7A, login required)

New feature later? Add its router file and one include_router line here.
"""

from fastapi import APIRouter

from app.api.openapi_errors import errors
from app.api.routes import alerts, auth, fx, market, me, portfolio, settings, stream, watchlist

# The errors each group of routes can return, documented in /openapi.json
# (app/api/openapi_errors.py). Route-specific ones (404, 409, 429) are
# declared on the routes themselves.
#   400 a body that isn't JSON     401 no / bad token     403 disabled account
#   422 invalid input
PRIVATE = errors(400, 401, 403, 422)

api_router = APIRouter()
api_router.include_router(auth.router, responses=errors(400, 422))
api_router.include_router(me.router, responses=PRIVATE)
api_router.include_router(watchlist.router, responses=PRIVATE)
api_router.include_router(settings.router, responses=PRIVATE)
api_router.include_router(portfolio.router, responses=PRIVATE)
api_router.include_router(alerts.router, responses=PRIVATE)
api_router.include_router(market.router, responses=errors(422))
api_router.include_router(fx.router, responses=errors(422))
api_router.include_router(stream.router)
