"""Every request / response shape, importable from `app.schemas`."""

from app.schemas.account import (
    FxRatesResponse,
    MoveRequest,
    SettingsResponse,
    SettingsUpdate,
    StarRequest,
    WatchlistImportRequest,
    WatchlistImportResponse,
    WatchlistResponse,
)
from app.schemas.auth import MeResponse, MeUpdate, RefreshRequest, TokenResponse, UserRegister
from app.schemas.errors import ErrorResponse, FieldError
from app.schemas.health import HealthResponse, ReadyResponse
from app.schemas.market import (
    ChartPointResponse,
    CoinQuoteResponse,
    CoinResponse,
    MarketCoinResponse,
    MarketChartResponse,
    MarketCoinsResponse,
    MarketQuotesResponse,
    QuoteResponse,
)

__all__ = [
    "FxRatesResponse",
    "MoveRequest",
    "SettingsResponse",
    "SettingsUpdate",
    "StarRequest",
    "WatchlistImportRequest",
    "WatchlistImportResponse",
    "WatchlistResponse",
    "ChartPointResponse",
    "CoinQuoteResponse",
    "CoinResponse",
    "ErrorResponse",
    "FieldError",
    "HealthResponse",
    "MarketChartResponse",
    "MarketCoinResponse",
    "MarketCoinsResponse",
    "MarketQuotesResponse",
    "MeResponse",
    "MeUpdate",
    "QuoteResponse",
    "ReadyResponse",
    "RefreshRequest",
    "TokenResponse",
    "UserRegister",
]
