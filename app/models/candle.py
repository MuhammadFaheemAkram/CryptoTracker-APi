"""
CANDLES (Phase 5): the market's history, in three resolutions.

    candles_1m    one row per coin per MINUTE      kept 14 days, in DAILY partitions
    candles_1h    one row per coin per HOUR        kept forever
    candles_1d    one row per coin per DAY (UTC)   kept forever
    candle_sync   how far each coin's history has been fetched from the
                  exchanges (the worker's bookmark)

A CANDLE (OHLCV) sums up every trade in its time bucket:
    open    the first price        high    the highest
    close   the last price         low     the lowest
    volume  how much traded, in the coin itself (0.42 BTC); NULL when the
            source doesn't say (CoinGecko's polled prices, the simulated market)
A line chart draws the closes; a candlestick chart draws all four.

THE BUCKET IS THE EXCHANGE'S TIME
A trade at 12:00:59.900 that reaches us at 12:01:00.100 belongs to the
12:00 candle. Keying by OUR clock would move trades between minutes
depending on network lag.

WHERE THE ROWS COME FROM
    candles_1m  the ingester, from the prices it accepts (provisional, final = false),
                then the worker replaces each closed minute with Coinbase's
                own candle (final = true): the exchange saw every trade, our
                ticker stream may not have (it batches trades under load)
    candles_1h  the worker: rolled up from minutes every minute; the first
    candles_1d  run also fetches history from the exchange (hours for a
                month, days since the coin was listed)
See app/services/candle_sync.py.

WHY ONLY MINUTES ARE PARTITIONED
32 coins x 1,440 minutes = 46,080 rows a day, and minutes are only kept 14
days: dropping a day is DROP TABLE on its partition (instant, no VACUUM),
and a query for "the last 24 hours" opens only 1-2 partitions (pruning).
Hours (280,000 rows a year) and days (11,680) are small enough for one table.
TrackLite's events table taught the same pattern (app/services/candle_partitions.py).

NO FOREIGN KEY ON candles_1m
Every insert into a table with a foreign key checks the parent row, and the
minutes are written every 5 s by the leader. Coins are never deleted (a
delisted coin is `is_listed = false`), so the check would never catch
anything. Hours and days keep their foreign key: they're written once a
minute at most.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, CheckConstraint, DateTime, ForeignKey, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Money

# candles_1m_20261215: every minute partition's name.
MINUTE_PARTITION_PREFIX = "candles_1m_"

OHLC_CHECK = "low > 0 AND low <= open AND low <= close AND high >= open AND high >= close AND (volume IS NULL OR volume >= 0)"


class MinuteCandle(Base):
    """
    One coin, one minute. PARTITION BY RANGE (bucket_start), one partition
    per UTC day. The primary key includes bucket_start: PostgreSQL requires
    every unique key of a partitioned table to contain the partition key
    (each partition checks uniqueness only among its own rows).

    open_at / close_at: when the first and the last price of the minute were
    true. They let two partial candles of the same minute MERGE in any order
    (two flushes, a late tick, a new leader's first flush): the earlier
    open_at keeps its open, the later close_at keeps its close
    (app/market/candles.py, merge rule).
    """

    __tablename__ = "candles_1m"
    __table_args__ = (
        CheckConstraint(OHLC_CHECK, name="ohlc_consistent"),
        {"postgresql_partition_by": "RANGE (bucket_start)"},
    )

    coin_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    bucket_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    open: Mapped[Decimal] = mapped_column(Money)
    high: Mapped[Decimal] = mapped_column(Money)
    low: Mapped[Decimal] = mapped_column(Money)
    close: Mapped[Decimal] = mapped_column(Money)
    volume: Mapped[Decimal | None] = mapped_column(Money)
    open_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    close_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # True: the exchange's own candle replaced ours. The ingester never
    # changes a final minute again.
    final: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))


class HourCandle(Base):
    __tablename__ = "candles_1h"
    __table_args__ = (CheckConstraint(OHLC_CHECK, name="ohlc_consistent"),)

    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="CASCADE"), primary_key=True)
    bucket_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    open: Mapped[Decimal] = mapped_column(Money)
    high: Mapped[Decimal] = mapped_column(Money)
    low: Mapped[Decimal] = mapped_column(Money)
    close: Mapped[Decimal] = mapped_column(Money)
    volume: Mapped[Decimal | None] = mapped_column(Money)


class DayCandle(Base):
    __tablename__ = "candles_1d"
    __table_args__ = (CheckConstraint(OHLC_CHECK, name="ohlc_consistent"),)

    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="CASCADE"), primary_key=True)
    bucket_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    open: Mapped[Decimal] = mapped_column(Money)
    high: Mapped[Decimal] = mapped_column(Money)
    low: Mapped[Decimal] = mapped_column(Money)
    close: Mapped[Decimal] = mapped_column(Money)
    volume: Mapped[Decimal | None] = mapped_column(Money)


class CandleSync(Base):
    """
    The worker's bookmark, per coin and resolution (app/services/candle_sync.py):

        bitcoin   1m   synced_until 12:05   every minute before 12:05 is
                                            Coinbase's own (final)
        bitcoin   1h   history_done true    the first month was fetched
        bitcoin   1d   history_done true    back to the first day Coinbase has

    venue: whose history it is ("coinbase" / "coingecko"). A coin whose
    primary source changes starts a new bookmark.
    """

    __tablename__ = "candle_sync"
    __table_args__ = (CheckConstraint("resolution IN ('1m', '1h', '1d')", name="resolution_known"),)

    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="CASCADE"), primary_key=True)
    resolution: Mapped[str] = mapped_column(String(2), primary_key=True)
    venue: Mapped[str] = mapped_column(String(20))
    # Everything before this moment is the exchange's own (NULL: not started).
    synced_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The oldest bucket fetched so far, and whether that's as far as it goes.
    oldest_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    history_done: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
