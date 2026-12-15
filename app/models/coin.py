"""
The market's two tables: what a coin IS, and what it COSTS right now.

    coins           the catalogue: name, rank, supply, market cap ...
                    changes every few minutes at most (Phase 3 refreshes it
                    from CoinGecko every 5 minutes)
    coin_sources    where each coin's PRICE comes from (Phase 3): an
                    exchange product (Coinbase "BTC-USD") and/or CoinGecko
    quotes_latest   one row per coin: its latest price
                    changes many times a second from Phase 2 (in memory and
                    Redis first; this table is the durable copy)

The same split as the apps' Coin and Quote types, for the same reason: a
price tick must not rewrite (or lock, or invalidate) a coin's whole row.

THE ID IS TEXT, AND IT NEVER CHANGES
`bitcoin`, `matic-network`, `shiba-inu`: CoinGecko's ids, the ones the apps'
seed already uses, and the ones the apps have stored in their watchlists and
holdings since Phase 4. A coin's SYMBOL and NAME may change (Polygon's MATIC
became POL, Render's RNDR became RENDER; both are in the seed), so nothing
may ever point at a coin by its symbol. A text primary key also makes every
URL readable: GET /v1/market/coins/bitcoin.

A coin is never DELETED (stars and holdings point at it); a delisted one is
marked `is_listed = false` and leaves the market list.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, CheckConstraint, Double, DateTime, ForeignKey, Integer, Sequence, String, func, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Money, TimestampMixin

# Lower-case letters, digits and dashes, as CoinGecko writes them. Checked by
# the database too, so a bad id can't get in through any door.
COIN_ID_PATTERN = r"^[a-z0-9]+(-[a-z0-9]+)*$"


class Coin(TimestampMixin, Base):
    __tablename__ = "coins"
    __table_args__ = (
        CheckConstraint(f"id ~ '{COIN_ID_PATTERN}' AND length(id) <= 64", name="id_format"),
        CheckConstraint("rank IS NULL OR rank >= 1", name="rank_positive"),
        CheckConstraint(
            "market_cap >= 0 AND volume_24h >= 0 AND circulating_supply >= 0 AND all_time_high >= 0",
            name="amounts_not_negative",
        ),
        CheckConstraint("total_supply IS NULL OR total_supply >= 0", name="total_supply_not_negative"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    # Upper-case for display ("BTC"). The seed (and CoinGecko) send lower-case;
    # the loader upper-cases it once, so every client shows the same thing.
    symbol: Mapped[str] = mapped_column(String(20))
    name: Mapped[str] = mapped_column(String(100))
    # Market-cap rank. NOT unique: during a catalogue refresh two coins can
    # briefly share a rank, and a new coin may have none yet (NULL, listed last).
    rank: Mapped[int | None] = mapped_column(Integer)

    market_cap: Mapped[Decimal] = mapped_column(Money)
    volume_24h: Mapped[Decimal] = mapped_column(Money)
    circulating_supply: Mapped[Decimal] = mapped_column(Money)
    # NULL = no fixed supply (Ethereum, Dogecoin on CoinGecko): a fact, not "0".
    total_supply: Mapped[Decimal | None] = mapped_column(Money)
    all_time_high: Mapped[Decimal] = mapped_column(Money)

    # Prices over the last 7 days, oldest first, for the market rows' little
    # chart. DOUBLE PRECISION, not NUMERIC: points to DRAW, never added up.
    # Phase 1 took it from the apps' seed, Phase 3 from CoinGecko; Phase 5
    # computes it from our own hourly candles (app/services/candle_sync.py).
    sparkline_7d: Mapped[list[float]] = mapped_column(ARRAY(Double), server_default=text("'{}'"))
    # Where the sparkline came from: seed / coingecko / candles. Once it's
    # "candles", the catalogue refresh stops writing CoinGecko's over it
    # (otherwise the two would take turns every 5 minutes).
    sparkline_source: Mapped[str] = mapped_column(String(20), server_default=text("'seed'"))

    # False = delisted: left out of the market list, still found by id.
    is_listed: Mapped[bool] = mapped_column(server_default=text("true"))
    # When CoinGecko last updated this coin's market data, as of our last
    # refresh (Phase 3). A coin whose data stopped moving months ago (MATIC
    # since its migration to POL) is visible here: a fact for a human to act
    # on, never a reason to delete or rename anything automatically.
    market_data_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def __repr__(self) -> str:
        return f"<Coin {self.id} {self.symbol}>"


class LatestQuote(Base):
    """
    One row per coin: the latest price and its 24 h change.

    Phase 1 fills it from the seed (source "seed"). From Phase 2 the ingester
    keeps the live value in memory and Redis and writes this row every few
    seconds (app/ingester/quote_store.py), so:
      - a new leader starts from a recent price, not the seed;
      - the API still has prices when Redis is down.

    Two times, on purpose:
      quoted_at     when the price was TRUE (the exchange's time from Phase 3;
                    the simulated market's clock now). Shown as updatedAt.
      received_at   when WE got it. received_at - quoted_at = the feed's lag,
                    which Phase 8 measures.

    seq: the market's batch number when this row was written. A new leader
    continues numbering from max(seq) at least, so phones never see the
    sequence go backwards (app/market/snapshot.py).
    """

    __tablename__ = "quotes_latest"
    __table_args__ = (CheckConstraint("price > 0", name="price_positive"),)

    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="CASCADE"), primary_key=True)
    price: Mapped[Decimal] = mapped_column(Money)
    # Percent (2.41 = +2.41 %), a display figure: DOUBLE PRECISION is enough.
    change_24h_pct: Mapped[float] = mapped_column(Double)
    # seed / simulated / coinbase / coingecko (Phases 1-3)
    source: Mapped[str] = mapped_column(String(20))
    # When this price was TRUE (not when the row was written).
    quoted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    seq: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))

    def __repr__(self) -> str:
        return f"<LatestQuote {self.coin_id} {self.price}>"


class CoinSource(Base):
    """
    Where a coin's price comes from (Phase 3). One row per (coin, venue):

        bitcoin       coinbase    BTC-USD    priority 1   (live, every trade)
        bitcoin       coingecko   bitcoin    priority 2   (polled every 60 s)
        tron          coingecko   tron       priority 2   (Coinbase has no TRX-USD)

    The ENABLED row with the lowest priority is the coin's PRIMARY source.
    Every other one is a fallback, used only while the primary's price is
    stale (app/market/state.py): when Coinbase is unreachable, CoinGecko's
    polled prices keep the market moving at no extra cost (the poller asks for
    every coin in one request anyway).

    Built by the worker (app/services/sources_refresh.py) from Coinbase's
    product list and the coin's CURRENT symbol, so a rename (RNDR -> RENDER)
    finds the new product by itself. A human can set enabled = false on a
    wrong match (two coins sharing a symbol): the worker never turns it back
    on.
    """

    __tablename__ = "coin_sources"
    __table_args__ = (CheckConstraint("priority >= 1", name="priority_positive"),)

    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="CASCADE"), primary_key=True)
    venue: Mapped[str] = mapped_column(String(20), primary_key=True)  # coinbase / coingecko
    product_id: Mapped[str] = mapped_column(String(64))  # "BTC-USD" on Coinbase, the coin id on CoinGecko
    priority: Mapped[int] = mapped_column(Integer)
    enabled: Mapped[bool] = mapped_column(server_default=text("true"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:
        return f"<CoinSource {self.coin_id} {self.venue} {self.product_id}>"


# THE INGESTER'S TERM NUMBER (Phase 2): every process that becomes the leader
# takes the next value (app/ingester/leader.py) and writes with it. Redis
# refuses writes that carry a LOWER term than one it has already seen: a
# "fencing token", so a leader that was replaced while it was frozen can't
# overwrite its successor's prices when it wakes up (app/market/snapshot.py).
# A database sequence, because it never goes backwards, even when Redis is
# emptied or both ingesters restart.
INGESTER_TERM_SEQUENCE = Sequence("ingester_term_seq", metadata=Base.metadata)
