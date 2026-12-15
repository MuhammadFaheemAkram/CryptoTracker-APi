"""
WHEN IS A PRICE TOO OLD TO TRUST? (Phase 3)

Every quote carries `updatedAt`: when the price was TRUE. How old is too old
depends on where it came from, because sources report at different speeds:

    coinbase    a trade, or a heartbeat confirming "no trade since", every
                second: 60 s of silence means the connection is broken
    coingecko   an aggregate CoinGecko itself refreshes about once a minute,
                and we ask once a minute: up to ~2 minutes old is normal
    simulated / seed / anything else: 60 s

Used in two places, with the same rule:
  - the leader (app/market/state.py): a FALLBACK source may replace the
    primary's price only once the primary's price is stale, and a jump is
    only filtered against a price that is still fresh;
  - the API (app/services/market_view.py): each quote says `"stale": true`
    when it's too old, so a phone can grey it out instead of showing an old
    price as if it were live.

Android analogy: the "last updated 3 min ago" label under a cached screen.
The server says WHETHER it's stale (its clock is right; a phone's may not
be); the phone decides how to show it.
"""

from datetime import datetime

from app.core.config import settings

SOURCE_COINBASE = "coinbase"
SOURCE_COINGECKO = "coingecko"

# Prices nobody traded at: the seed file's (the apps' bundled numbers) and
# the simulated market's (our random walk). A REAL source always replaces
# them, whatever their times, because their times say when WE wrote them,
# not when the market was there. Found in the live check: Phase 2's
# simulated MATIC, dated December, refused CoinGecko's real (February) price
# forever as "older"; a fresh install would do the same with the seed.
PRETEND_SOURCES = ("seed", "simulated")


def real_replaces_pretend(current_source: str, new_source: str) -> bool:
    """True when a real price arrives for a coin that only has a pretend one."""
    return current_source in PRETEND_SOURCES and new_source not in PRETEND_SOURCES


def stale_after_seconds(source: str) -> float:
    if source == SOURCE_COINGECKO:
        return settings.polled_quote_stale_seconds
    return settings.quote_stale_seconds


def is_stale(source: str, quoted_at: datetime, now: datetime) -> bool:
    return (now - quoted_at).total_seconds() > stale_after_seconds(source)
