"""
The sort keys behind the watchlist's order (app/domain/fractional_index.py,
ported from RoamReady with its tests): examples,
Hypothesis rules, and the one database fact they depend on (COLLATE "C").
"""

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from app.domain.fractional_index import (
    DIGITS,
    FIRST_KEY,
    MAX_KEY_LENGTH,
    InvalidKeyError,
    is_valid_key,
    key_between,
    keys_for,
)


def test_the_basic_cases():
    assert key_between(None, None) == "V"
    assert key_between("V", None) == "W"  # at the end: one step up
    assert key_between(None, "V") == "F"  # at the start: halfway down
    assert key_between("V", "W") == "VV"  # neighbours: one more digit
    assert key_between("V", "Wk") == "W"  # room for a shorter key
    assert key_between("zz", None) == "zz1"
    assert key_between("z", "z1") == "z0V"


def test_digits_are_in_ascii_order():
    # The whole scheme relies on this: Python's < on these strings = digit order.
    assert list(DIGITS) == sorted(DIGITS)


def test_appending_keeps_keys_short():
    keys = keys_for(100)
    assert keys == sorted(keys)
    assert len(set(keys)) == 100
    assert keys[0] == FIRST_KEY
    assert max(len(key) for key in keys) == 3  # a 100-coin list ends around "zz8"


@pytest.mark.parametrize("key", ["", "V0", "a b", "é", "V" * (MAX_KEY_LENGTH + 1), "-1"])
def test_invalid_keys(key):
    assert not is_valid_key(key)
    with pytest.raises(InvalidKeyError):
        key_between(key, None)


def test_before_must_be_before_after():
    with pytest.raises(InvalidKeyError):
        key_between("W", "V")
    with pytest.raises(InvalidKeyError):
        key_between("V", "V")


# ------------------------------------------------------------ Hypothesis rules

valid_keys = st.text(alphabet=DIGITS, min_size=1, max_size=12).filter(is_valid_key)


@given(first=valid_keys, second=valid_keys)
def test_a_key_fits_between_any_two_different_keys(first, second):
    if first == second:
        return
    low = min(first, second)
    high = max(first, second)
    middle = key_between(low, high)
    assert is_valid_key(middle)
    assert low < middle < high


@given(key=valid_keys)
def test_keys_fit_before_and_after_any_key(key):
    before = key_between(None, key)
    after = key_between(key, None)
    assert is_valid_key(before) and before < key
    assert is_valid_key(after) and after > key


@given(positions=st.lists(st.integers(min_value=0, max_value=10_000), min_size=1, max_size=200))
def test_any_sequence_of_inserts_stays_in_order(positions):
    """
    Insert coins at random positions (the start, the end, between any two),
    the way people drag things around. The keys must always stay sorted and
    distinct, and stay valid.
    """
    keys: list[str] = []
    for position in positions:
        index = position % (len(keys) + 1)
        before = keys[index - 1] if index > 0 else None
        after = keys[index] if index < len(keys) else None
        keys.insert(index, key_between(before, after))
    assert keys == sorted(keys)
    assert len(set(keys)) == len(keys)
    for key in keys:
        assert is_valid_key(key)


def test_squeezing_into_one_gap_grows_keys_slowly():
    # The worst case: always insert right after the first coin. Measured:
    # about one digit per 5 inserts (100 inserts -> 21 characters,
    # "V00000000000000000001"). The server rebalances past 24 (sync_push.py).
    keys = ["V", "W"]
    for _ in range(100):
        keys.insert(1, key_between(keys[0], keys[1]))
    assert keys == sorted(keys)
    assert len(keys[1]) == 21


# --------------------------------------------- the database must agree with Python


@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(keys=st.lists(valid_keys, min_size=2, max_size=30, unique=True))
async def test_postgres_sorts_keys_like_python(db, keys):
    """
    COLLATE "C" = byte order, like Python. Under a language collation
    (en_US) "a" < "B": the coins would come back in a different order than
    the phone shows. Checked on the watchlist column's own collation.
    """
    rows = await db.execute(
        text('SELECT key FROM unnest(CAST(:keys AS text[])) AS key ORDER BY key COLLATE "C"'), {"keys": keys}
    )
    assert [row.key for row in rows] == sorted(keys)


async def test_the_sort_key_column_uses_byte_order(db):
    collation = await db.scalar(
        text(
            "SELECT collation_name FROM information_schema.columns "
            "WHERE table_name = 'watchlist_items' AND column_name = 'position'"
        )
    )
    assert collation == "C"
    # And the classic difference, so the reason is visible:
    language_order = await db.scalar(text("SELECT 'a' < 'B' COLLATE \"en_US\""))
    byte_order = await db.scalar(text("SELECT 'a' < 'B' COLLATE \"C\""))
    assert language_order is True
    assert byte_order is False
