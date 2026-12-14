"""
The market in Redis (app/market/snapshot.py): the one write script (snapshot
+ seq + fencing + publish, atomically) and the readers. Real Redis, database 3.
"""

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.market.snapshot import (
    BATCH_CHANNEL,
    QUOTES_KEY,
    SEQ_KEY,
    TERM_KEY,
    FencedError,
    quote_json,
    read_heartbeat,
    read_seq,
    read_snapshot,
    write_batch,
)
from app.market.state import LiveQuote

NOW = datetime(2026, 12, 13, 12, 0, 30, 123000, tzinfo=UTC)


def quote(coin_id: str, price: str, change: float = 1.5) -> LiveQuote:
    return LiveQuote(coin_id, Decimal(price), change, "simulated", NOW, NOW)


async def test_a_quote_is_stored_in_the_wires_shape_with_money_as_text():
    assert json.loads(quote_json(quote("shiba-inu", "0.000024045620000000", -0.23))) == {
        "coinId": "shiba-inu",
        "price": "0.00002404562",
        "change24hPct": -0.23,
        "source": "simulated",
        "updatedAt": "2026-12-13T12:00:30.123Z",
    }


async def test_a_batch_updates_the_snapshot_bumps_the_seq_and_is_published(redis):
    listener = redis.pubsub()
    await listener.subscribe(BATCH_CHANNEL)
    await listener.get_message(timeout=1)  # the subscribe confirmation

    first = await write_batch(redis, term=1, seq_floor=1, now=NOW, quotes=[quote("bitcoin", "67240.5"), quote("tether", "1.0002")])
    assert (first.seq, first.published, first.snapshot_was_missing) == (1, True, True)
    second = await write_batch(redis, term=1, seq_floor=2, now=NOW, quotes=[quote("bitcoin", "67300")])
    assert (second.seq, second.snapshot_was_missing) == (2, False)

    snapshot = await read_snapshot(redis)
    assert snapshot.seq == 2
    assert snapshot.quotes["bitcoin"]["price"] == "67300"
    assert snapshot.quotes["tether"]["price"] == "1.0002"  # untouched by batch 2

    messages = []
    for _ in range(2):
        message = await listener.get_message(timeout=1)
        messages.append(json.loads(message["data"]))
    assert [message["seq"] for message in messages] == [1, 2]
    assert [entry["coinId"] for entry in messages[1]["quotes"]] == ["bitcoin"]  # only what moved
    await listener.aclose()


async def test_with_no_quotes_it_is_only_a_heartbeat(redis):
    await write_batch(redis, term=1, seq_floor=1, now=NOW, quotes=[quote("bitcoin", "1")])
    result = await write_batch(redis, term=1, seq_floor=2, now=datetime(2026, 12, 13, 12, 5, tzinfo=UTC), quotes=[])
    assert (result.seq, result.published) == (1, False)
    assert await read_seq(redis) == 1
    assert await read_heartbeat(redis) == datetime(2026, 12, 13, 12, 5, tzinfo=UTC)


async def test_a_lower_term_is_refused_and_writes_nothing(redis):
    """FENCING: leader 7 took over; leader 6 wakes up and tries to write."""
    await write_batch(redis, term=7, seq_floor=1, now=NOW, quotes=[quote("bitcoin", "70000")])
    with pytest.raises(FencedError) as refused:
        await write_batch(redis, term=6, seq_floor=2, now=NOW, quotes=[quote("bitcoin", "60000")])
    assert refused.value.stored_term == 7
    snapshot = await read_snapshot(redis)
    assert (snapshot.seq, snapshot.quotes["bitcoin"]["price"]) == (1, "70000")
    # ...the same term, or a newer one, is accepted.
    await write_batch(redis, term=7, seq_floor=2, now=NOW, quotes=[quote("bitcoin", "70100")])
    await write_batch(redis, term=8, seq_floor=3, now=NOW, quotes=[quote("bitcoin", "70200")])
    assert await redis.get(TERM_KEY) == "8"


async def test_after_redis_loses_everything_the_seq_continues_from_the_leaders_floor(redis):
    for number in range(1, 6):
        await write_batch(redis, term=3, seq_floor=number, now=NOW, quotes=[quote("bitcoin", str(100 + number))])
    await redis.flushdb()  # a Redis restart without persistence
    result = await write_batch(redis, term=3, seq_floor=6, now=NOW, quotes=[quote("bitcoin", "200")])
    assert result.seq == 6  # not 1: phones never see the market go backwards
    assert result.snapshot_was_missing
    assert await redis.get(SEQ_KEY) == "6"
    assert await redis.get(TERM_KEY) == "3"  # the term is written again too


async def test_a_reader_sees_one_batch_or_the_next_never_a_mix(redis):
    """
    Writes race reads: every snapshot read must have ALL its coins at the same
    batch (each batch moves every coin to the batch's own number).
    """
    coins = ["bitcoin", "ethereum", "solana", "tether"]

    async def writer():
        for number in range(1, 201):
            batch = []
            for coin_id in coins:
                batch.append(quote(coin_id, str(number)))
            await write_batch(redis, term=1, seq_floor=number, now=NOW, quotes=batch)

    async def reader(results: list):
        for _ in range(200):
            snapshot = await read_snapshot(redis)
            if snapshot is not None:
                results.append(snapshot)
            await asyncio.sleep(0)

    seen = []
    await asyncio.gather(writer(), reader(seen), reader(seen))
    assert len(seen) > 50
    for snapshot in seen:
        prices = set()
        for coin_id in coins:
            prices.add(snapshot.quotes[coin_id]["price"])
        assert prices == {str(snapshot.seq)}


async def test_nothing_written_reads_as_nothing(redis):
    assert await read_snapshot(redis) is None
    assert await read_seq(redis) is None
    assert await read_heartbeat(redis) is None
    assert await redis.exists(QUOTES_KEY) == 0
