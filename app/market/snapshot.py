"""
THE MARKET IN REDIS: one snapshot for every API process, one channel for
every change.

    ct:market:quotes      HASH    coin id -> {"coinId","price","change24hPct","source","updatedAt"}
    ct:market:seq         STRING  the number of the latest batch
    ct:market:term        STRING  the highest leader term seen (the fencing token)
    ct:market:heartbeat   STRING  when the leader last wrote, epoch ms
    ct:market:batches     PUB/SUB {"seq": 1042, "quotes": [ ...only what moved... ]}

WRITER: only the ingester's leader, every 250 ms, through ONE Lua script
(WRITE_SCRIPT). Redis runs a script ATOMICALLY: no other command runs in
the middle of it. So "update the hash + bump the seq + publish the batch"
happens as one step, and a reader can never see the hash of batch 1042
with the seq of batch 1041. Phase 4 needs exactly that: a phone subscribes
to the channel FIRST, then reads the snapshot; every batch with a higher
seq than the snapshot is new to it, every lower one is already included.

READERS: the API (read_snapshot, read_seq, read_heartbeat), and from
Phase 4 every WebSocket process (the channel).

THE SEQUENCE NUMBER (seq)
One number per batch, always going UP, across leaders and across Redis
restarts:
  - Redis INCRs it inside the script (one leader at a time, so it's simple);
  - the leader also passes a FLOOR (its last seq + 1, or after a takeover
    max(seq) from quotes_latest + 1): if Redis was emptied and INCR says 1,
    the floor wins. Phones never see the market go backwards.

FENCING: WHY A LEADER NEEDS A TOKEN
The advisory lock (app/ingester/leader.py) makes sure only one ingester
LEADS. But a leader can be frozen (a long GC pause, a laptop lid, SIGSTOP)
while PostgreSQL decides it's gone and lets the standby take over. When the
old one wakes up, it still believes it leads and writes one more batch of
old prices over the new leader's. Martin Kleppmann's fix (Designing
Data-Intensive Applications, ch. 8): every leader gets a number that only
grows (its TERM, from a PostgreSQL sequence), sends it with every write,
and the STORAGE refuses a number lower than one it has already seen. Here
the storage is Redis and the check is the first lines of WRITE_SCRIPT. A
refused leader stops leading (FencedError).
A missing term (Redis was emptied) is "0": any leader is accepted, and the
first write stores its term again.
"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime

from redis.asyncio import Redis

from app.domain.money import decimal_to_text
from app.market.state import LiveQuote
from app.schemas.common import utc_z_text

QUOTES_KEY = "ct:market:quotes"
SEQ_KEY = "ct:market:seq"
TERM_KEY = "ct:market:term"
HEARTBEAT_KEY = "ct:market:heartbeat"
BATCH_CHANNEL = "ct:market:batches"

# KEYS: quotes hash, seq, term, heartbeat
# ARGV: term, seq floor, now (epoch ms), channel, then coin id / quote JSON pairs
# Returns {status, number}:
#   {-1, stored term}  FENCED: a newer leader exists, nothing was written
#   { 0, seq}          heartbeat only (no quotes in this call)
#   { 1, seq}          written and published as batch `seq`
#   { 2, seq}          the same, but the hash DIDN'T EXIST before this write
#                      (first run, or Redis lost its data): the leader must
#                      send every coin again to make the snapshot whole
WRITE_SCRIPT = """
local stored_term = tonumber(redis.call('GET', KEYS[3]) or '0')
local term = tonumber(ARGV[1])
if term < stored_term then
  return {-1, stored_term}
end
if term > stored_term then
  redis.call('SET', KEYS[3], ARGV[1])
end
redis.call('SET', KEYS[4], ARGV[3])
if #ARGV < 5 then
  return {0, tonumber(redis.call('GET', KEYS[2]) or '0')}
end
local had_snapshot = redis.call('EXISTS', KEYS[1])
local seq = redis.call('INCR', KEYS[2])
local floor = tonumber(ARGV[2])
if seq < floor then
  seq = floor
  redis.call('SET', KEYS[2], string.format('%d', seq))
end
local values = {}
for i = 5, #ARGV, 2 do
  redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
  values[#values + 1] = ARGV[i + 1]
end
redis.call('PUBLISH', ARGV[4], '{"seq":' .. string.format('%d', seq) .. ',"quotes":[' .. table.concat(values, ',') .. ']}')
if had_snapshot == 0 then
  return {2, seq}
end
return {1, seq}
"""

# The seq and the whole hash in ONE atomic read (a plain GET then HGETALL
# could see batch 1042's seq with batch 1043's prices).
READ_SCRIPT = """
local seq = redis.call('GET', KEYS[2])
if not seq then
  return {'', {}}
end
return {seq, redis.call('HGETALL', KEYS[1])}
"""


class FencedError(Exception):
    """A leader with a higher term has written: this process must stop leading."""

    def __init__(self, our_term: int, stored_term: int):
        super().__init__(f"Fenced: our term {our_term}, Redis has seen term {stored_term}.")
        self.our_term = our_term
        self.stored_term = stored_term


@dataclass(frozen=True)
class WriteResult:
    seq: int
    published: bool  # False for a heartbeat-only call
    snapshot_was_missing: bool


@dataclass(frozen=True)
class Snapshot:
    seq: int
    quotes: dict[str, dict]  # coin id -> the quote's JSON, parsed


def quote_json(quote: LiveQuote) -> str:
    """
    One quote as stored in the hash AND sent in a batch: already the wire's
    camelCase shape, so readers pass it on without rebuilding it. Money as
    exact text, like everywhere else.
    """
    body = {
        "coinId": quote.coin_id,
        "price": decimal_to_text(quote.price),
        "change24hPct": quote.change_24h_pct,
        "source": quote.source,
        "updatedAt": utc_z_text(quote.quoted_at),
    }
    return json.dumps(body, separators=(",", ":"))


def epoch_ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


async def write_batch(redis: Redis, term: int, seq_floor: int, now: datetime, quotes: list[LiveQuote]) -> WriteResult:
    """
    The leader's one write (see WRITE_SCRIPT). With no quotes it's only a
    heartbeat ("I'm alive, the market is just quiet"). Raises FencedError.
    """
    args: list = [term, seq_floor, epoch_ms(now), BATCH_CHANNEL]
    for quote in quotes:
        args.append(quote.coin_id)
        args.append(quote_json(quote))
    script = redis.register_script(WRITE_SCRIPT)
    status, number = await script(keys=[QUOTES_KEY, SEQ_KEY, TERM_KEY, HEARTBEAT_KEY], args=args)
    if status == -1:
        raise FencedError(term, int(number))
    return WriteResult(seq=int(number), published=status > 0, snapshot_was_missing=status == 2)


async def read_snapshot(redis: Redis) -> Snapshot | None:
    """The whole market, consistently. None when there's no snapshot (no leader has written yet)."""
    script = redis.register_script(READ_SCRIPT)
    seq_text, flat = await script(keys=[QUOTES_KEY, SEQ_KEY], args=[])
    if seq_text == "" or len(flat) == 0:
        return None
    quotes = {}
    # HGETALL comes back flat: [field, value, field, value, ...]
    for index in range(0, len(flat), 2):
        quotes[flat[index]] = json.loads(flat[index + 1])
    return Snapshot(seq=int(seq_text), quotes=quotes)


async def read_seq(redis: Redis) -> int | None:
    """Just the latest batch number: one cheap GET (the API's "has anything changed?")."""
    value = await redis.get(SEQ_KEY)
    if value is None:
        return None
    return int(value)


async def read_heartbeat(redis: Redis) -> datetime | None:
    """When the leader last wrote (None: no leader has written, or Redis was emptied)."""
    value = await redis.get(HEARTBEAT_KEY)
    if value is None:
        return None
    return datetime.fromtimestamp(int(value) / 1000, tz=UTC)
