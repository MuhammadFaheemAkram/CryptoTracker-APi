"""
One way to build an outgoing HTTP client, so every upstream call has:
  - a User-Agent naming the product (Coinbase refuses requests without one);
  - a TIMEOUT. httpx's default is 5 s per step; ours is explicit, because a
    call without a timeout is a task that can hang forever;
  - certificates from certifi (httpx's default). python.org's macOS Python
    ships without CA certificates of its own, so anything relying on the
    system's would fail there with CERTIFICATE_VERIFY_FAILED.
"""

import ssl

import certifi
import httpx

from app.core.config import settings

DEFAULT_TIMEOUT_SECONDS = 10.0


def make_http_client(base_url: str, headers: dict[str, str] | None = None, transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
    """`transport` lets the tests answer with recorded responses (httpx.MockTransport)."""
    all_headers = {"User-Agent": settings.http_user_agent, "Accept": "application/json"}
    if headers is not None:
        all_headers.update(headers)
    return httpx.AsyncClient(
        base_url=base_url,
        headers=all_headers,
        timeout=DEFAULT_TIMEOUT_SECONDS,
        transport=transport,
    )


def tls_context() -> ssl.SSLContext:
    """For the WebSocket feed (websockets doesn't use httpx): certifi's CA bundle, explicitly."""
    return ssl.create_default_context(cafile=certifi.where())
