"""The AMQP 1.0 layout of an event and the management API's consumer list."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest
from rstream.encoding import decode_frame, encode_frame
from snodra import EventHeaders, Failed, OutgoingEvent
from snodra_rabbitmq import (
    CONTENT_TYPE,
    KEY_ANNOTATION,
    decode_message,
    encode_message,
    parse_consumers,
)

AMQP_ANNOTATIONS = b"\x00Sr"
AMQP_PROPERTIES = b"\x00Ss"
AMQP_APPLICATION_PROPERTIES = b"\x00St"
AMQP_DATA = b"\x00Su"


def event(*, key: str | None = "order-42") -> OutgoingEvent:
    event_id = "0f0e0d0c-0b0a-4908-8706-050403020100"
    headers = {
        EventHeaders.TYPE: "orders.Placed",
        EventHeaders.ID: event_id,
        EventHeaders.CORRELATION_ID: "correlation-1",
        EventHeaders.TIMESTAMP: "2026-11-26T10:00:00.123Z",
        EventHeaders.SOURCE: "orders-service",
        EventHeaders.USER_ID: "user-7",
        EventHeaders.TRACEPARENT: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "x-extra": "café",
    }
    return OutgoingEvent(
        source="snodra.events",
        id=event_id,
        type_name="orders.Placed",
        key=key,
        headers=headers,
        payload=b'{"id":"0f0e0d0c","amount":42}',
    )


def test_the_message_is_one_data_section_with_the_wire_sections() -> None:
    encoded = encode_message(event())
    assert encoded.count(AMQP_DATA) == 1, "exactly one data section"
    assert encoded.count(AMQP_ANNOTATIONS) == 1
    assert encoded.count(AMQP_PROPERTIES) == 1
    assert encoded.count(AMQP_APPLICATION_PROPERTIES) == 1
    assert b"\x00Sw" not in encoded, "no footer"
    assert b"\x00Sq" not in encoded, "no delivery annotations"


def test_the_properties_carry_the_id_as_a_string_and_json_as_a_symbol() -> None:
    encoded = encode_message(event())
    # message-id is an AMQP string, content-type an AMQP symbol.
    assert b"\xa1\x24" + event().id.encode() in encoded
    assert b"\xa3\x10" + CONTENT_TYPE.encode() in encoded


def test_the_annotation_and_application_properties_are_the_events() -> None:
    encoded = encode_message(event())
    assert b"\xa3\r" + KEY_ANNOTATION.encode() in encoded, "the annotation key is a symbol"
    assert b"\xa1\x08order-42" in encoded
    decoded_key, headers, payload = decode_message(encoded)
    assert decoded_key == "order-42"
    assert headers == event().headers
    assert payload == event().payload


def test_an_unkeyed_event_has_no_routing_annotation() -> None:
    encoded = encode_message(event(key=None))
    assert KEY_ANNOTATION.encode() not in encoded
    key, headers, payload = decode_message(encoded)
    assert key is None
    assert headers[EventHeaders.ID] == event().id
    assert payload == event().payload


def test_a_consumer_without_snodra_member_is_still_a_member() -> None:
    body = [
        {
            "queue": {"name": "snodra.events-0", "vhost": "/"},
            "properties": {"name": "orders-service.default", "snodra-member": "member-1"},
            "connection_details": {"name": "snodra-messaging"},
            "subscription_id": 1,
        },
        {
            "queue": {"name": "snodra.events-1", "vhost": "/"},
            "properties": {"name": "orders-service.default"},
            "connection_details": {"name": "other-client"},
            "subscription_id": 4,
        },
        {
            "queue": {"name": "snodra.events-1", "vhost": "/"},
            "properties": {},
            "connection_details": {"name": "snodra-event-browser"},
            "subscription_id": 2,
        },
    ]
    consumers = parse_consumers(body)
    assert [(consumer.name, consumer.stream, consumer.member) for consumer in consumers] == [
        ("orders-service.default", "snodra.events-0", "member-1"),
        ("orders-service.default", "snodra.events-1", "other-client:4"),
    ]


def test_a_paged_consumer_list_is_read() -> None:
    body: Any = {"items": [{"queue": {"name": "s-0"}, "properties": {"name": "p", "snodra-member": "m"}}]}
    assert [(consumer.name, consumer.stream, consumer.member) for consumer in parse_consumers(body)] == [
        ("p", "s-0", "m")
    ]


def test_a_malformed_consumer_list_is_a_failure() -> None:
    bodies: tuple[Any, ...] = ({}, [1], [{"queue": "s-0"}], [{"queue": {"name": 3}}])
    for body in bodies:
        with pytest.raises(Failed):
            parse_consumers(body)


def _stats_response(correlation_id: int, code: int, stats: dict[str, int]) -> bytes:
    payload = correlation_id.to_bytes(4, "big") + code.to_bytes(2, "big") + len(stats).to_bytes(4, "big")
    for name, value in stats.items():
        encoded = name.encode()
        payload += len(encoded).to_bytes(2, "big") + encoded + value.to_bytes(8, "big", signed=True)
    return (0x801C).to_bytes(2, "big") + (1).to_bytes(2, "big") + payload


def test_stream_stats_frames_are_encoded_and_decoded_by_the_client() -> None:
    from snodra_rabbitmq.streamwire import StreamStatsRequest, StreamStatsResponse

    request = StreamStatsRequest(correlation_id=7, stream="orders")
    encoded = encode_frame(request)
    assert encoded == bytes.fromhex("00000010001c00010000000700066f7264657273")
    assert decode_frame(encoded[4:]) == request
    decoded = decode_frame(_stats_response(7, 1, {"first_chunk_id": 40, "committed_chunk_id": 57, "offset_lag": 0}))
    assert isinstance(decoded, StreamStatsResponse)
    assert [(stat.name, stat.value) for stat in decoded.properties] == [
        ("first_chunk_id", 40),
        ("committed_chunk_id", 57),
        ("offset_lag", 0),
    ]


async def test_stream_stats_reads_the_properties_and_maps_no_first_chunk_to_minus_one() -> None:
    from snodra_rabbitmq.streamwire import StreamStats, StreamStatsRequest, StreamStatsResponse, stream_stats

    class _Sequence:
        def __init__(self) -> None:
            self.values = iter((4, 5))

        def next(self) -> int:
            return next(self.values)

    class _FakeClient:
        def __init__(self, response: Any) -> None:
            self._corr_id_seq = _Sequence()
            self.response = response
            self.requests: list[Any] = []

        async def sync_request(self, frame: Any, resp_schema: Any, raise_exception: bool = True) -> Any:
            self.requests.append((frame, resp_schema, raise_exception))
            return self.response

    full = SimpleNamespace(
        properties=[
            SimpleNamespace(name="first_chunk_id", value=40),
            SimpleNamespace(name="committed_chunk_id", value=57),
        ]
    )
    client = _FakeClient(full)
    found = await stream_stats(cast(Any, client), "orders")
    assert found == StreamStats(first_chunk_id=40, committed_chunk_id=57)
    assert found.has_chunk
    request, schema_cls, raised = client.requests[0]
    assert isinstance(request, StreamStatsRequest)
    assert (request.correlation_id, request.stream, schema_cls, raised) == (4, "orders", StreamStatsResponse, True)

    empty = _FakeClient(SimpleNamespace(properties=[SimpleNamespace(name="first_chunk_id", value=-1)]))
    found = await stream_stats(cast(Any, empty), "orders")
    assert found == StreamStats(first_chunk_id=-1, committed_chunk_id=-1)
    assert not found.has_chunk

    absent = _FakeClient(SimpleNamespace(properties=[]))
    assert await stream_stats(cast(Any, absent), "orders") == StreamStats(first_chunk_id=-1, committed_chunk_id=-1)


def _chunk(first: int, records: int = 1, timestamp: int = 0) -> Any:
    return SimpleNamespace(chunk_first_offset=first, num_records=records, timestamp=timestamp)


async def test_bounds_read_the_statistics_first_and_cache_eventless_streams() -> None:
    from snodra_rabbitmq.rabbitmq import bounds_with
    from snodra_rabbitmq.streamwire import StreamStats

    cache: dict[tuple[str, int, str], tuple[int, int]] = {}
    key = ("n1", 5552, "orders-0")

    async def stats(first: int, committed: int) -> StreamStats:
        return StreamStats(first_chunk_id=first, committed_chunk_id=committed)

    async def first_read() -> Any:
        return _chunk(5)

    async def last_read() -> Any:
        return _chunk(9, records=2, timestamp=77)

    reads = 0

    async def silent() -> None:
        nonlocal reads
        reads += 1
        return None

    async def ok_first() -> Any:
        nonlocal reads
        reads += 1
        return _chunk(5)

    async def ok_last() -> Any:
        nonlocal reads
        reads += 1
        return _chunk(9, records=2, timestamp=77)

    # No first chunk: empty with no read.
    assert await bounds_with(key, cache, lambda: stats(-1, -1), ok_first, ok_last, "orders-0") == (0, 0, 0, True)
    assert reads == 0

    # Chunks of offset-tracking entries only: both reads quiet, found empty and remembered.
    assert await bounds_with(key, cache, lambda: stats(0, 4), silent, silent, "orders-0") == (0, 0, 0, True)
    assert reads == 2
    assert cache[key] == (0, 4)
    assert await bounds_with(key, cache, lambda: stats(0, 4), silent, silent, "orders-0") == (0, 0, 0, True)
    assert reads == 2, "unchanged statistics are not read again"

    # New chunks since: read again and forget the cache.
    assert await bounds_with(key, cache, lambda: stats(0, 9), ok_first, ok_last, "orders-0") == (5, 11, 77, False)
    assert reads == 4
    assert key not in cache

    # One quiet read beside one that answered is a failure.
    async def quiet() -> None:
        return None

    with pytest.raises(Failed, match="one read answered"):
        await bounds_with(key, cache, lambda: stats(0, 1), quiet, ok_last, "orders-0")

    # The first and last reads must find two equal answers: order them by offset either way.
    async def swapped_first() -> Any:
        return _chunk(9, records=2, timestamp=77)

    async def swapped_last() -> Any:
        return _chunk(5)

    assert await bounds_with(key, cache, lambda: stats(0, 1), swapped_first, swapped_last, "orders-0") == (
        5,
        11,
        77,
        False,
    )

    # A failed statistics read does no chunk read.
    before = reads

    async def failing() -> StreamStats:
        raise Failed("down")

    with pytest.raises(Failed, match="down"):
        await bounds_with(key, cache, failing, ok_first, ok_last, "orders-0")
    assert reads == before
