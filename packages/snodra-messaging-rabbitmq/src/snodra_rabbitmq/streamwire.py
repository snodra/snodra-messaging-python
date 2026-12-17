"""The stream protocol's StreamStats command, hand-encoded because this add-on's pinned client lacks it.

The command (key 0x001c, response key 0x801c) carries a correlation id and the stream's name; the answer is a
response code and a map of named statistics: ``first_chunk_id`` and ``committed_chunk_id``, -1 (or absent) when
the stream holds no chunk. The request and response frame classes register in the client's frame registry so its
own connection reads the answer like any other response.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Final, cast

from rstream import schema
from rstream.client import Client
from rstream.constants import Key, T

STREAM_STATS_KEY: Final = 0x001C
"""The stream protocol's StreamStats command."""


def _extend_key(name: str, value: int) -> Key:
    """Adds ``name`` = ``value`` to the client's key enum without touching its members (the client's decoder
    looks the key up by value)."""
    enum_type: Any = Key
    member: Key = object.__new__(Key)
    raw: Any = member
    member._name_ = name
    member._value_ = value
    raw._sort_order_ = value
    raw.__objclass__ = Key
    enum_type._value2member_map_[value] = member
    enum_type._member_map_[name] = member
    return member


_STREAM_STATS: Final = _extend_key("StreamStats", STREAM_STATS_KEY)


@dataclass
class StreamStatsRequest(schema.Frame):
    key = _STREAM_STATS
    correlation_id: int = field(metadata={"type": T.uint32})
    stream: str = field(metadata={"type": T.string})


@dataclass
class StreamStat(schema.Struct):
    name: str = field(metadata={"type": T.string})
    value: int = field(metadata={"type": T.int64})


@dataclass
class StreamStatsResponse(schema.Frame, is_response=True):
    key = _STREAM_STATS
    correlation_id: int = field(metadata={"type": T.uint32})
    response_code: int = field(metadata={"type": T.uint16})
    properties: list[StreamStat] = field(metadata={"type": [StreamStat]})


for _frame in (StreamStatsRequest, StreamStat, StreamStatsResponse):
    cast(Any, _frame).prepare()


@dataclass(frozen=True, slots=True)
class StreamStats:
    """A stream's statistics: its first chunk id and committed chunk id, -1 when it holds no chunk."""

    first_chunk_id: int
    committed_chunk_id: int

    @property
    def has_chunk(self) -> bool:
        """Whether the stream holds any chunk (a first chunk id of 0 or more)."""
        return self.first_chunk_id >= 0


async def stream_stats(client: Client, stream: str) -> StreamStats:
    """Asks ``stream``'s statistics on ``client`` (the stream's leader connection).

    A statistic the broker does not name reads as -1; a refused command raises the client's server error for the
    response code (a missing stream raises ``StreamDoesNotExist``)."""
    sequence: Any = client._corr_id_seq  # the client exposes no public correlation-id source
    response = await client.sync_request(
        StreamStatsRequest(sequence.next(), stream),
        resp_schema=StreamStatsResponse,
        raise_exception=True,
    )
    values = {stat.name: int(stat.value) for stat in response.properties}
    first = values.get("first_chunk_id", -1)
    committed = values.get("committed_chunk_id", -1)
    return StreamStats(first_chunk_id=first if first >= 0 else -1, committed_chunk_id=committed)
