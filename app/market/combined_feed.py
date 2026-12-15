"""
SEVERAL FEEDS AS ONE (Phase 3): the live market is Coinbase's WebSocket AND
CoinGecko's poller at the same time.

    CombinedFeed([coinbase, polling]).ticks()
        one task per feed, each putting its ticks into ONE queue;
        ticks() hands them out in arrival order

Android analogy: Flow's merge(flowA, flowB).

The queue is bounded (10,000 ticks). If the market state ever fell that far
behind (it doesn't: applying a tick takes ~2 µs), the feeds would WAIT at
put() instead of the ingester's memory growing without limit: backpressure,
the queue's job.

A feed that CRASHES (a bug: network trouble is handled inside each feed)
makes ticks() raise, so the leader stops loudly instead of quietly running
with half its market.
"""

import asyncio
from collections.abc import AsyncIterator

from app.market.ticks import MarketFeed, Tick

QUEUE_SIZE = 10_000


class CombinedFeed:
    def __init__(self, feeds: list[MarketFeed]):
        self.feeds = list(feeds)
        names = []
        for feed in self.feeds:
            names.append(feed.name)
        self.name = "+".join(names)

    async def ticks(self) -> AsyncIterator[Tick]:
        queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_SIZE)
        failed: asyncio.Future = asyncio.get_running_loop().create_future()

        async def pump(feed: MarketFeed) -> None:
            try:
                async for tick in feed.ticks():
                    await queue.put(tick)
                raise RuntimeError(f"the {feed.name} feed ended")
            except asyncio.CancelledError:
                raise
            except BaseException as error:
                if not failed.done():
                    failed.set_exception(error)

        tasks = []
        for feed in self.feeds:
            tasks.append(asyncio.create_task(pump(feed), name=f"feed:{feed.name}"))
        getting = None
        try:
            while True:
                if failed.done():
                    failed.result()  # raises the feed's error
                # Fast path: ticks already waiting are handed out directly.
                try:
                    tick = queue.get_nowait()
                except asyncio.QueueEmpty:
                    tick = None
                if tick is not None:
                    yield tick
                    continue
                # Nothing waiting: sleep until a tick arrives OR a feed fails.
                getting = asyncio.ensure_future(queue.get())
                done, _ = await asyncio.wait([getting, failed], return_when=asyncio.FIRST_COMPLETED)
                if getting in done:
                    tick = getting.result()
                    getting = None
                    yield tick
        finally:
            if getting is not None:
                getting.cancel()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def summary(self) -> str:
        parts = []
        for feed in self.feeds:
            summary = getattr(feed, "summary", None)
            if summary is not None:
                parts.append(summary())
        return "; ".join(parts)
