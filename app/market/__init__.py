"""
The live market (Phase 2): pieces shared by the ingester (which WRITES the
market) and the API (which READS it).

    ticks.py            Tick (one price from a feed) and the MarketFeed interface
    simulated_feed.py   the apps' random walk, ported: SimulatedFeed
    state.py            MarketState: the latest quote per coin + what moved
    snapshot.py         the Redis side: the snapshot hash, the batch channel,
                        the fencing check, all in one Lua script
"""
