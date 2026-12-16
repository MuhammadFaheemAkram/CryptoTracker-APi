"""
Every model, imported in one place.

Importing `app.models` registers every table on Base.metadata, which is what
Alembic's autogenerate and the tests' create_all() read.
"""

from app.models.account_data import FxRate, UserSettings, WatchlistItem
from app.models.alert import Notification, PriceAlert
from app.models.portfolio import Portfolio, PortfolioTransaction
from app.models.base import Base
from app.models.candle import MINUTE_PARTITION_PREFIX, CandleSync, DayCandle, HourCandle, MinuteCandle
from app.models.coin import COIN_ID_PATTERN, Coin, CoinSource, LatestQuote
from app.models.device import Device
from app.models.rate_limit import RateLimitCounter
from app.models.refresh_token import RefreshToken
from app.models.user import User

__all__ = [
    "Base",
    "FxRate",
    "UserSettings",
    "WatchlistItem",
    "Portfolio",
    "PortfolioTransaction",
    "Notification",
    "PriceAlert",
    "CandleSync",
    "DayCandle",
    "HourCandle",
    "MINUTE_PARTITION_PREFIX",
    "MinuteCandle",
    "COIN_ID_PATTERN",
    "Coin",
    "CoinSource",
    "LatestQuote",
    "Device",
    "RateLimitCounter",
    "RefreshToken",
    "User",
]
