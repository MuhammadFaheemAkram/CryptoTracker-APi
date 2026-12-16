"""
Opaque page cursors for keyset pagination (Phase 6B's transactions, Phase
7A's notifications).

    next page = rows strictly BEFORE (created_at, id) of the last row shown

The phone passes the cursor back, never builds or reads it: base64url of
"moment|id". Opaque means we may change what's inside without breaking an app.
"""

import base64
import binascii
import uuid
from datetime import datetime

from app.core.exceptions import BusinessRuleError


def encode_cursor(after: tuple[datetime, uuid.UUID]) -> str:
    """An opaque cursor: the phone passes it back, never builds or reads it."""
    raw = f"{after[0].isoformat()}|{after[1]}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        moment, transaction_id = base64.urlsafe_b64decode(padded).decode().split("|")
        at = datetime.fromisoformat(moment)
        if at.tzinfo is None:
            raise ValueError("naive")
        return at, uuid.UUID(transaction_id)
    except (ValueError, binascii.Error, UnicodeDecodeError):
        raise BusinessRuleError("That cursor isn't one this API gave out.") from None
