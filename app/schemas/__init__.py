"""Every request / response shape, importable from `app.schemas`."""

from app.schemas.auth import MeResponse, MeUpdate, RefreshRequest, TokenResponse, UserRegister
from app.schemas.errors import ErrorResponse, FieldError
from app.schemas.health import HealthResponse, ReadyResponse
from app.schemas.market import (
    CoinQuoteResponse,
    CoinResponse,
    MarketCoinResponse,
    MarketCoinsResponse,
    MarketQuotesResponse,
    QuoteResponse,
)

__all__ = [
    "CoinQuoteResponse",
    "CoinResponse",
    "ErrorResponse",
    "FieldError",
    "HealthResponse",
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
