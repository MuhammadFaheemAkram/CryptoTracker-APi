"""
FastAPI dependencies (dependency injection), carried over from FlagKit.

WHO ARE YOU?
    Authorization: Bearer <JWT access token>  ->  get_current_user()
        401 no / bad token · 403 disabled account

The market routes ask for NO user: they are public. Only /v1/me... (and from
Phase 6 your watchlist, portfolio and alerts) depend on CurrentUser.

ASYNC: every dependency here is `async def`. A plain `def` dependency would
be sent to the thread pool on every request, a hop we don't need.

Android analogy: Hilt. A route asks for `MarketServiceDep` and FastAPI builds
the chain (database session -> service) for each request. FastAPI caches a
dependency WITHIN one request: get_current_user and a service share the same
database session.
"""

from typing import Annotated

import uuid

from fastapi import Depends, Header
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import get_db
from app.core.exceptions import UnauthorizedError
from app.core.security import InvalidTokenError, decode_access_token
from app.models import User
from app.repositories import UserRepository
from app.core.redis_client import get_redis_bytes
from app.services import AuthService, MarketService, MeService
from app.services.alert_service import AlertService, NotificationService
from app.services.chart_service import ChartService
from app.services.device_service import DeviceService
from app.services.portfolio_history import PortfolioHistoryService
from app.services.portfolio_service import PortfolioService
from app.services.settings_service import SettingsService
from app.services.watchlist_service import WatchlistService
from app.services.auth_service import refuse_disabled

# "An AsyncSession, created by get_db()".
DbSession = Annotated[AsyncSession, Depends(get_db)]


# Reads "Authorization: Bearer <token>". tokenUrl adds Swagger's "Authorize"
# button. auto_error=False: we raise OUR 401 (the one error shape).
oauth2_scheme = OAuth2PasswordBearer(tokenUrl=f"{settings.api_v1_prefix}/auth/login", auto_error=False)

INVALID_TOKEN_MESSAGE = "Invalid or expired token. Please log in again."


async def get_current_user(
    db: DbSession,
    token: Annotated[str | None, Depends(oauth2_scheme)],
) -> User:
    """The bearer token -> the logged-in User (loaded fresh on every request)."""
    if token is None:
        raise UnauthorizedError("Not authenticated. Log in and send 'Authorization: Bearer <token>'.")

    try:
        user_id = decode_access_token(token)  # microseconds of CPU: fine on the loop
    except InvalidTokenError:
        raise UnauthorizedError(INVALID_TOKEN_MESSAGE)

    user = await UserRepository(db).get_by_id(user_id)
    if user is None:
        raise UnauthorizedError(INVALID_TOKEN_MESSAGE)
    refuse_disabled(user)
    return user


CurrentUser = Annotated[User, Depends(get_current_user)]


# ------------------------------------------------------------------ services


async def get_auth_service(db: DbSession) -> AuthService:
    return AuthService(db)


async def get_me_service(db: DbSession, user: CurrentUser) -> MeService:
    return MeService(db, user)


async def get_device_service(db: DbSession, user: CurrentUser) -> DeviceService:
    return DeviceService(db, user)


async def get_installation_id(
    x_installation_id: Annotated[
        uuid.UUID | None,
        Header(
            alias="X-Installation-ID",
            description="The app installation's id (a UUID the app makes once and keeps). "
            "Sent at login, so logging out stops this phone's price alerts (Phase 7B).",
        ),
    ] = None,
) -> uuid.UUID | None:
    """Missing = an unknown client (Swagger, curl): the session isn't tied to a device."""
    return x_installation_id


InstallationId = Annotated[uuid.UUID | None, Depends(get_installation_id)]


async def get_market_service(db: DbSession) -> MarketService:
    """No user: the market is public."""
    return MarketService(db)


AuthServiceDep = Annotated[AuthService, Depends(get_auth_service)]
MeServiceDep = Annotated[MeService, Depends(get_me_service)]
DeviceServiceDep = Annotated[DeviceService, Depends(get_device_service)]
MarketServiceDep = Annotated[MarketService, Depends(get_market_service)]


async def get_chart_service(db: DbSession) -> ChartService:
    """Charts (Phase 5): the database, and Redis for the cache."""
    return ChartService(db, get_redis_bytes())


ChartServiceDep = Annotated[ChartService, Depends(get_chart_service)]


# ------------------------------------------------------------------ your data (Phase 6A)


async def get_watchlist_service(db: DbSession, user: CurrentUser) -> WatchlistService:
    return WatchlistService(db, user)


async def get_settings_service(db: DbSession, user: CurrentUser) -> SettingsService:
    return SettingsService(db, user)


WatchlistServiceDep = Annotated[WatchlistService, Depends(get_watchlist_service)]
SettingsServiceDep = Annotated[SettingsService, Depends(get_settings_service)]


# ------------------------------------------------------------------ the portfolio (Phase 6B)


async def get_portfolio_service(db: DbSession, user: CurrentUser) -> PortfolioService:
    return PortfolioService(db, user)


async def get_portfolio_history_service(db: DbSession, user: CurrentUser) -> PortfolioHistoryService:
    return PortfolioHistoryService(db, get_redis_bytes(), user)


PortfolioServiceDep = Annotated[PortfolioService, Depends(get_portfolio_service)]
PortfolioHistoryServiceDep = Annotated[PortfolioHistoryService, Depends(get_portfolio_history_service)]


# ------------------------------------------------------------------ alerts (Phase 7A)


async def get_alert_service(db: DbSession, user: CurrentUser) -> AlertService:
    return AlertService(db, user)


async def get_notification_service(db: DbSession, user: CurrentUser) -> NotificationService:
    return NotificationService(db, user)


AlertServiceDep = Annotated[AlertService, Depends(get_alert_service)]
NotificationServiceDep = Annotated[NotificationService, Depends(get_notification_service)]
