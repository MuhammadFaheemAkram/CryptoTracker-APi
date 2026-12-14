"""
HTTP CONDITIONAL REQUESTS: ETag + If-None-Match -> 304.
(The read half of FlagKit's http_cache.py, gzip negotiation included since
Phase 2; If-Match for writes arrives with Phase 6, if it needs it.)

    first load     GET /v1/market/coins
                   200 + the list, ETag: "mk-3f9a1c0e5b7d2a4e"

    next load      GET /v1/market/coins
                   If-None-Match: "mk-3f9a1c0e5b7d2a4e"
                   304 Not Modified, NO body        <- "your copy is current"

The ETag is a HASH OF THE BODY. Same bytes -> same tag, on every process,
after every restart. Change one price -> a new tag.

HONEST NOTE ABOUT THIS API: from Phase 2 prices move every second, so the
coin LIST will rarely answer 304 while the market is open. The tag still
earns its place: on a single coin's metadata, on the catalogue while the
market is paused or quiet (a stablecoin at night), and from Phase 5 on chart
ranges, which only change when a candle closes.

STRONG vs WEAK: for If-None-Match, HTTP compares WEAKLY (RFC 9110 13.1.2):
W/"x" matches "x", so a proxy that weakened our tag (nginx does, when it
gzips a body) still gets 304s.

Android analogy: OkHttp's Cache sends If-None-Match by itself when you give
it a cache directory; URLSession does the same with its URLCache.
"""

import hashlib
import json

from fastapi import Request, Response


def content_etag(prefix: str, body: dict) -> str:
    """
    A strong ETag from the JSON itself: sort_keys + no spaces make the SAME
    content always produce the SAME bytes (canonical JSON), whatever the dict
    order was. 16 hex characters (64 bits) is plenty to tell versions apart.
    """
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f'"{prefix}-{digest}"'


def _opaque(tag: str) -> str:
    """W/"abc" -> "abc" (weak comparison ignores the W/ prefix)."""
    tag = tag.strip()
    if tag.startswith("W/"):
        return tag[2:]
    return tag


def if_none_match_matches(request: Request, *etags: str) -> bool:
    """
    True when the client already has this version. The header may list
    several tags ("a", "b") or be "*" (= "any version you have"). Several
    current tags may be given: the plain and the gzip representation of the
    same content are both "your copy is current" (Phase 2).
    """
    header = request.headers.get("if-none-match")
    if header is None:
        return False
    if header.strip() == "*":
        return True
    for candidate in header.split(","):
        if _opaque(candidate) in etags:
            return True
    return False


def accepts_gzip(request: Request) -> bool:
    """
    Does the client take a gzip body? (From FlagKit.) Accept-Encoding:
    "gzip, deflate, br", or "gzip;q=0" (= explicitly NOT gzip), or "*".
    OkHttp and URLSession both send "Accept-Encoding: gzip" on their own and
    unzip the body transparently, so the apps get this for free.
    """
    header = request.headers.get("accept-encoding")
    if not header:
        return False
    for item in header.split(","):
        parts = item.strip().split(";")
        coding = parts[0].strip().lower()
        if coding not in ("gzip", "x-gzip", "*"):
            continue
        quality = 1.0
        for parameter in parts[1:]:
            name, _, value = parameter.strip().partition("=")
            if name.strip().lower() == "q":
                try:
                    quality = float(value)
                except ValueError:
                    quality = 0.0
        return quality > 0
    return False


def not_modified(headers: dict[str, str]) -> Response:
    """304: no body, but the same validators and cache rules (RFC 9110 15.4.5)."""
    return Response(status_code=304, headers=headers)
