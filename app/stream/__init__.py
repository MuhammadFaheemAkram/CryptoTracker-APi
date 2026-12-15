"""
The live stream to the apps (Phase 4): GET /v1/ws.

    protocol.py   the messages, as code (docs/STREAM_PROTOCOL.md is the prose)
    hub.py        one Redis subscription + the market in memory, per process
    session.py    one phone: a receiver, a sender (the only writer), the limits
"""
