"""
FRACTIONAL INDEXING: the watchlist's order, one row per move (Phase 6).

Ported unchanged from RoamReady (its trip stops), where it was built and
proven with Hypothesis. Here it orders a person's starred coins.

THE PROBLEM WITH `sortIndex: Int` (what the iOS app stores today)

    0 bitcoin   1 ethereum   2 solana

Drag solana to the top: it becomes 0, bitcoin 1, ethereum 2. THREE rows
change for one move, and two phones reordering at the same time renumber
the same rows: one move silently undoes the other.

THE IDEA: SORT KEYS YOU CAN ALWAYS FIT ANOTHER KEY BETWEEN

Think of each coin's key as a fraction between 0 and 1, written in base 62:

    "V" = 0.V   bitcoin
    "k" = 0.k   ethereum
    "s" = 0.s   solana

Moving solana to the top only needs a key BEFORE "V", for example "F". ONE
row changes, the others keep their keys. Between ANY two different keys
there is always room for another one ("V" and "W" -> "VV"), so no move ever
forces a renumbering.

Equal keys are harmless: the order is `ORDER BY position, coin_id`, so ties
are broken the same way everywhere. (The server also locks a person's
watchlist while it writes, so equal keys only come from an import of the
same gap; a move into a gap with no room re-keys the list, see
app/services/watchlist_service.py.)

DIGITS: 0-9 A-Z a-z, in that order, which is plain ASCII order. Python
compares strings by code point, so "B" < "a" in Python; PostgreSQL's
default collation would say otherwise ("a" < "B", dictionary order). The
column is therefore declared COLLATE "C" (byte order) in
app/models/watchlist.py. A test checks the database sorts keys exactly
like Python.

RULES FOR A VALID KEY: 1..MAX_KEY_LENGTH digits from DIGITS, and it doesn't
end with "0". (A trailing "0" adds nothing: "V0" = "V" as a fraction, and it
would leave no room before "V0" that isn't also before "V".)

This is the algorithm used by Figma and by the `fractional-indexing`
libraries (David Greenspan's midpoint), simplified: no integer part, and
appending uses an "increment" step so keys stay short when coins are added
at the end, which is what people do most.

The SERVER computes every key here: the phone says "after ethereum", not a
key. The apps never need to port this file.
"""

DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
BASE = len(DIGITS)  # 62
MAX_KEY_LENGTH = 64
FIRST_KEY = "V"  # the middle digit: room on both sides for the first coin
REBALANCE_LENGTH = 24  # a key longer than this makes the server re-key the watchlist


class InvalidKeyError(ValueError):
    """A key that breaks the rules, or a `before` that isn't before `after`."""


def _digit_value(character: str) -> int:
    return DIGITS.index(character)


def is_valid_key(key: str) -> bool:
    if not 1 <= len(key) <= MAX_KEY_LENGTH:
        return False
    if key.endswith(DIGITS[0]):
        return False
    for character in key:
        if character not in DIGITS:
            return False
    return True


def _midpoint(low: str, high: str | None) -> str:
    """
    A key strictly between `low` and `high` (None = "1.0", above every key).
    `low` may be "" (= 0.0, below every key). Greenspan's midpoint:

      1. Skip the digits both keys share: between "Vb" and "Vk" the answer
         starts with "V" and continues with the midpoint of "b" and "k".
      2. First digits far enough apart: take the digit halfway ("b".."k" -> "f").
      3. Adjacent digits ("V" and "W"): keep low's digit and find a key
         above the rest of low ("V" + midpoint(rest, None) -> "Vk").
         Or, if high has more digits, high's first digit alone fits:
         between "V" and "Wk" the key "W" works ("V" < "W" < "Wk").
    """
    if high is not None:
        shared = 0
        while True:
            low_digit = low[shared] if shared < len(low) else DIGITS[0]
            if low_digit != high[shared]:
                break
            shared = shared + 1
        if shared > 0:
            return high[:shared] + _midpoint(low[shared:], high[shared:])

    low_value = 0
    if low:
        low_value = _digit_value(low[0])
    high_value = BASE
    if high is not None:
        high_value = _digit_value(high[0])

    if high_value - low_value > 1:
        return DIGITS[(low_value + high_value) // 2]
    if high is not None and len(high) > 1:
        return high[0]
    return DIGITS[low_value] + _midpoint(low[1:], None)


def _key_after(key: str) -> str:
    """
    A short key after `key`, for "add at the end" (the common case):
    increase the first digit that can be increased and drop the rest.

        "V" -> "W"      "Vk" -> "W"      "zz3" -> "zz4"      "zz" -> "zz1"

    From the first key "V", 30 appends fit in one digit, then 61 more per
    extra digit: a 100-coin watchlist ends around "zz8". (Plain midpoints would
    add a digit every ~6 appends.)

    Keys still grow when someone keeps adding at the end, or keeps squeezing
    coins into the same gap. The watchlist service REBALANCES a list (fresh short
    keys for every coin, app/services/watchlist_service.py) when a key gets longer
    than REBALANCE_LENGTH, long before MAX_KEY_LENGTH.
    """
    for index in range(len(key)):
        value = _digit_value(key[index])
        if value < BASE - 1:
            return key[:index] + DIGITS[value + 1]
    return key + DIGITS[1]


def key_between(before: str | None, after: str | None) -> str:
    """
    The key for a coin placed between `before` and `after` (None = the start / the end).

        key_between(None, None)  -> "V"        the first coin
        key_between("V", None)   -> "W"        at the end
        key_between(None, "V")   -> "F"        at the start
        key_between("V", "W")    -> "VV"       between two neighbours

    Raises InvalidKeyError for invalid keys, or when before >= after.
    """
    if before is not None and not is_valid_key(before):
        raise InvalidKeyError(f"invalid key {before!r}")
    if after is not None and not is_valid_key(after):
        raise InvalidKeyError(f"invalid key {after!r}")
    if before is not None and after is not None and before >= after:
        raise InvalidKeyError(f"{before!r} is not before {after!r}")

    if before is None and after is None:
        return FIRST_KEY
    if after is None:
        return _key_after(before)
    if before is None:
        return _midpoint("", after)
    return _midpoint(before, after)


def keys_for(count: int) -> list[str]:
    """`count` increasing keys for a fresh list (a rebalanced watchlist)."""
    keys = []
    previous = None
    for _ in range(count):
        key = key_between(previous, None)
        keys.append(key)
        previous = key
    return keys


def keys_between(before: str | None, after: str | None, count: int) -> list[str]:
    """
    `count` increasing keys, all strictly between `before` and `after`
    (None = the start / the end): an import appends a RUN of coins in
    one gap.

    WHY NOT key_between() IN A LOOP? Each new key would land between the
    previous one and `after`: the gap halves every time, and the keys grow
    by about one digit every 6 coins. Instead, BISECT: the middle coin gets
    the middle key, then each half is filled the same way. The keys grow
    with log2(count) halvings (about 7 for 100 coins), not with count.
    """
    if count <= 0:
        return []
    middle = count // 2
    middle_key = key_between(before, after)
    left = keys_between(before, middle_key, middle)
    right = keys_between(middle_key, after, count - middle - 1)
    return left + [middle_key] + right
