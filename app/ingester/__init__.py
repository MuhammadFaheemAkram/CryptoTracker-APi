"""
The INGESTER process (Phase 2): `python -m app.ingester`.

    leader.py        who leads: a PostgreSQL advisory lock + the term (fencing token)
    engine.py        what the leader does: feed -> state -> Redis + PostgreSQL
    feeds.py         which feed to run (settings.market_feed)
    quote_store.py   the leader's PostgreSQL reads and writes
    __main__.py      the process: standby -> leader -> standby ..., signals
"""
