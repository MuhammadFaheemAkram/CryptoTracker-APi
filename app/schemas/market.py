"""
The market's shapes: GET /v1/market/coins and GET /v1/market/coins/{id}.

    {
      "currency": "USD",
      "coins": [
        {
          "id": "bitcoin", "symbol": "BTC", "name": "Bitcoin", "rank": 1,
          "marketCap": "1324500000000", "volume24h": "42180000000",
          "circulatingSupply": "19710000", "totalSupply": "21000000",
          "allTimeHigh": "73750.07",
          "sparkline7d": [66182.571, 66036.131, ...],
          "quote": {"price": "67240.5", "change24hPct": 2.41, "source": "seed",
                    "updatedAt": "2026-12-13T09:00:00.000Z"}
        },
        ...
      ]
    }

WHY THE QUOTE IS NESTED, NOT FLAT LIKE THE APPS' SEED
Both apps already split one seed row into a Coin (what doesn't move) and a
Quote (what moves on every tick): their mappers call toCoin() and toQuote().
The wire now says the same thing. And from Phase 2 the two halves come from
different places (PostgreSQL for the catalogue, the ingester for prices), so
a coin may briefly have NO quote yet: `"quote": null`, never a fake 0.

COIN vs QUOTE TIMES
`quote.updatedAt` is when that price was TRUE (for an exchange tick: the
exchange's own time, Phase 3), not when we sent it. Nothing in this body
depends on the moment of the request, so the same market gives the same
bytes and the same ETag.
"""

from pydantic import Field

from app.schemas.common import CamelModel, DecimalText, UtcDateTime


class QuoteResponse(CamelModel):
    price: DecimalText
    change_24h_pct: float = Field(description="Percent, not a fraction: 2.41 means +2.41 %. A number (for display).")
    source: str = Field(description="Where the price came from: `coinbase` (live trades), `coingecko` (polled every 60 s), `simulated` (the demo market) or `seed`. Treat unknown values as \"some source\".")
    updated_at: UtcDateTime = Field(description="When this price was true.")
    stale: bool = Field(
        default=False,
        description="True when the price is older than its source should allow (60 s for live trades, 180 s for polled prices): show it as old, not as live.",
    )


class CoinResponse(CamelModel):
    id: str = Field(description="Stable forever (`bitcoin`). Symbols and names can change; ids never do.")
    symbol: str = Field(description="Upper-case ticker, e.g. `BTC`.")
    name: str
    rank: int | None = Field(description="Market-cap rank; null for a coin that has none yet.")
    market_cap: DecimalText
    volume_24h: DecimalText
    circulating_supply: DecimalText
    total_supply: DecimalText | None = Field(description="Null for coins with no fixed supply (a real distinction, not 0).")
    all_time_high: DecimalText
    sparkline_7d: list[float] = Field(description="Prices over the last 7 days, oldest first. Numbers: for drawing only.")
    quote: QuoteResponse | None = Field(description="The latest price; null until the coin has one.")


class MarketCoinsResponse(CamelModel):
    currency: str = Field(description="The currency of every price and amount in this body. Always `USD` (Phase 6 adds conversion).")
    coins: list[CoinResponse]


class MarketCoinResponse(CamelModel):
    """One coin, with the same `currency` envelope as the list."""

    currency: str
    coin: CoinResponse


class CoinQuoteResponse(QuoteResponse):
    """A quote that says which coin it belongs to (in the flat quotes list)."""

    coin_id: str


class MarketQuotesResponse(CamelModel):
    """
    GET /v1/market/quotes: the live snapshot, prices only (Phase 2).

    `seq` is the number of the market batch this snapshot includes. From
    Phase 4 a phone compares it with the stream's batches: a batch with a
    higher seq is news, a lower one is already in here.
    """

    currency: str
    seq: int = Field(description="The market batch this snapshot is up to date with. Only ever goes up.")
    quotes: list[CoinQuoteResponse]


class ChartPointResponse(CamelModel):
    """One closed bucket (a candle). Buckets in which nothing traded are absent, not zero."""

    time: UtcDateTime = Field(description="The bucket's START (a 5-minute bucket 12:05 covers 12:05:00-12:09:59.999).")
    open: DecimalText
    high: DecimalText
    low: DecimalText
    close: DecimalText = Field(description="The last price of the bucket: what a line chart draws.")
    volume: DecimalText | None = Field(description="How much traded, in the coin itself; null when the source doesn't say.")


class MarketChartResponse(CamelModel):
    """
    GET /v1/market/coins/{id}/chart?range=... (Phase 5): closed buckets only,
    oldest first. Append the live price from the stream after the last one.
    """

    coin_id: str
    currency: str
    range: str = Field(description="LIVE, 1D, 7D, 1M, 1Y or ALL, as asked.")
    resolution: str = Field(description="The bucket size: `1m`, `5m`, `1h`, `4h`, `1d`, or for ALL `1d`/`2d`/`7d`/`14d`/`30d`.")
    from_: UtcDateTime = Field(alias="from", description="The first bucket's start (included).")
    to: UtcDateTime = Field(description="The end of the last closed bucket (excluded).")
    next_update_at: UtcDateTime = Field(description="When the next bucket will be shown: asking before then returns the same chart.")
    points: list[ChartPointResponse]
