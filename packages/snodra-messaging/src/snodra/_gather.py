"""Scatter-gather: a query asked of every live instance of every owner of its type, through one hub, its answers
collected as parts until the hub's end.

See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Scatter-gather").
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from typing import Final, Literal, cast

from snodra._codec import Codec
from snodra._connection import OutboundRequest
from snodra._errors import DecodeError, ErrorCode, HubError, SnodraError, error_from_wire, no_handler_detail
from snodra._hubpb import hub_pb2
from snodra._messages import type_name
from snodra._retry import RetryPolicy
from snodra._send import Prepared, Sender

_UINT32_MAX: Final = 2**32 - 1


@dataclass(frozen=True)
class Part[R]:
    """One target's answer to a gather: the service and instance that answered, and its answer decoded (``value``) or
    its failure (``error``).

    ``error`` is a :class:`HubError` with the target's code and message (its handler's error, or a failure the hub saw
    for that target, such as ``HANDLER_DISCONNECTED`` or ``RESOURCE_EXHAUSTED``), or a :class:`DecodeError` when the
    target answered in a shape the result type does not read."""

    service: str
    """``ReplyPart.responder_service``."""
    instance: str
    """``ReplyPart.responder_instance``."""
    value: R | None
    """The answer; None when ``error`` is set."""
    error: SnodraError | None
    """The target's failure; None when it answered."""


@dataclass(frozen=True)
class Gathered[R]:
    """Everything a gather got by the hub's end."""

    parts: list[Part[R]]
    """One per answer, in arrival order, failed ones included."""
    targets: int
    """The parts the hub sent plus ``timed_out``: the targets of a gather that ended at its deadline or with every
    target answered. When ``max_results`` ended it, the targets the hub cancelled are counted nowhere: five targets
    and ``max_results=2`` give 2."""
    failed: int
    """The parts whose ``error`` is set (an answer that does not decode included)."""
    timed_out: int
    """The targets that had not answered by the deadline (``ReplyEnd.timed_out``): no part is there for them."""


class _GatherEntry(OutboundRequest):
    """A gather waiting for its end: it collects the ``ReplyPart`` frames of its id until the ``ReplyEnd``, or the
    hub's ``Error`` for the gather itself; a frame after that is dropped."""

    def __init__(self, message: hub_pb2.ClientMessage) -> None:
        super().__init__(message)
        self.parts: list[hub_pb2.ReplyPart] = []

    def take(self, m: hub_pb2.ServerMessage) -> bool:
        kind = m.WhichOneof("message")
        if kind == "part":
            if not self.answer.done():  # a part after the end, before its caller resumed, is no part of it
                self.parts.append(m.part)
            return True
        if kind in ("end", "error"):
            self.resolve(m)
            return True
        return False  # a Reply is no answer to a gather


async def gather[R](
    sender: Sender,
    query: object,
    result: type[R],
    *,
    max_results: int,
    timeout: float | None,  # noqa: ASYNC109 (the call's timeout)
    priority: int | None,
    headers: Mapping[str, str] | None,
    retry: RetryPolicy | Literal[False] | None,
) -> Gathered[R]:
    """A scatter-gather of query through one hub (never answered in-process): the parts decoded as ``result``, until
    the hub's ``ReplyEnd``. Each attempt of a retried gather is a new gather, with a fresh id and its own parts."""
    p = _prepare(sender, query, result, max_results, timeout, priority, headers, retry)
    type_ = type_name(query)

    async def attempt(template: hub_pb2.Request, chosen: float | None) -> Gathered[R]:
        # A gather is no unary request: a hub's NO_HANDLER means no live target there, and is the answer.
        # TODO(spec-gap): SG-10
        answered = await sender.route(template, chosen, entry=_GatherEntry, walk=False)
        m = answered.message
        if m.WhichOneof("message") == "error":
            raise error_from_wire(m.error, type_)
        end = m.end
        if end.HasField("error"):  # the hub never ends a gather with an error; one that does fails it whole
            raise error_from_wire(end.error, type_)
        entry = cast("_GatherEntry", answered.entry)
        return _assemble(sender.codec, type_, entry.parts, end, result)

    return await sender.with_retry(p, attempt)


def _prepare(
    sender: Sender,
    query: object,
    result: object,
    max_results: int,
    timeout: float | None,
    priority: int | None,
    headers: Mapping[str, str] | None,
    retry: RetryPolicy | Literal[False] | None,
) -> Prepared:
    """The gather's request (without its id), once its options are checked: nothing is sent."""
    if isinstance(max_results, bool) or not isinstance(max_results, int):
        raise TypeError(f"max_results must be an integer, got {max_results!r}")
    if not 0 <= max_results <= _UINT32_MAX:
        raise ValueError(f"max_results must be from 0 (no limit) to {_UINT32_MAX}, got {max_results!r}")
    p = sender.prepare(
        query,
        "query",
        routing_key=None,
        timeout=timeout,
        priority=priority,
        headers=headers,
        retry=retry,
        mode=hub_pb2.SCATTER_GATHER,
        response=result,
    )
    p.template.max_results = max_results
    return p


class _StreamedGatherEntry(_GatherEntry):
    """A gather whose parts are handed on as they arrive, not kept for the end."""

    def __init__(self, message: hub_pb2.ClientMessage, on_part: Callable[[hub_pb2.ReplyPart], None]) -> None:
        super().__init__(message)
        self._on_part = on_part

    def take(self, m: hub_pb2.ServerMessage) -> bool:
        if m.WhichOneof("message") == "part":
            if not self.answer.done():
                self._on_part(m.part)
            return True
        return super().take(m)


class _Final(Exception):
    """A failure of a streamed gather after a part arrived: a new gather would answer that part again, so it is never
    retried."""

    def __init__(self, error: BaseException) -> None:
        super().__init__(str(error))
        self.error = error


@dataclass(frozen=True)
class _End:
    error: BaseException | None


class GatherStream[R]:
    """The parts of a scatter-gather, each as it arrives, read inside ``async with``.

    ``app.queries.scatter_gather_stream(query, Item)`` sends nothing; ``async with ... as parts`` sends the gather, and
    ``async for part in parts`` yields every target's :class:`Part` in arrival order until the hub's end. A target's
    failure is a part with an ``error``; a failure of the whole gather (the errors of
    :meth:`~snodra.QueryBus.scatter_gather`) is raised from the loop after the parts that came before it. The counts of
    failed and timed-out targets are not part of the stream: use :meth:`~snodra.QueryBus.scatter_gather` when they
    matter. The retry policy applies until the first part arrives (a retry is a new gather); after it, a failure ends
    the stream. Leaving the block early abandons the gather: its later parts are dropped, and the hub cancels its
    targets at its own end. A stream is entered once.
    """

    def __init__(self, sender: Sender, prepared: Prepared, result: type[R], type_: str) -> None:
        self._sender = sender
        self._prepared = prepared
        self._result = result
        self._type = type_
        self._queue: asyncio.Queue[Part[R] | _End] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._items: AsyncGenerator[Part[R], None] | None = None

    async def __aenter__(self) -> GatherStream[R]:
        if self._task is not None:
            raise RuntimeError(f"a scatter-gather stream of {self._type} is entered once")
        self._task = asyncio.create_task(self._run(), name=f"scatter-gather {self._type}")
        self._items = self._read()
        return self

    async def __aexit__(self, *exc: object) -> None:
        items, self._items = self._items, None
        if items is not None:
            await items.aclose()
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def __aiter__(self) -> AsyncIterator[Part[R]]:
        if self._items is None:
            raise RuntimeError(
                f"the parts of {self._type} are read inside `async with app.queries.scatter_gather_stream(...) as "
                "parts`, with `async for`"
            )
        return self._items

    async def _read(self) -> AsyncGenerator[Part[R], None]:
        while True:
            item = await self._queue.get()
            if isinstance(item, _End):
                if item.error is not None:
                    raise item.error
                return
            yield item

    async def _run(self) -> None:
        arrived = False

        def on_part(p: hub_pb2.ReplyPart) -> None:
            nonlocal arrived
            arrived = True
            self._queue.put_nowait(_decoded(self._sender.codec, self._type, p, self._result))

        async def attempt(template: hub_pb2.Request, chosen: float | None) -> None:
            try:
                answered = await self._sender.route(
                    template, chosen, entry=lambda m: _StreamedGatherEntry(m, on_part), walk=False
                )
                m = answered.message
                if m.WhichOneof("message") == "error":
                    raise error_from_wire(m.error, self._type)
                if m.end.HasField("error"):
                    raise error_from_wire(m.end.error, self._type)
            except SnodraError as e:
                if arrived:
                    raise _Final(e) from e
                raise

        error: BaseException | None = None
        try:
            await self._sender.with_retry(self._prepared, attempt)
        except _Final as e:
            error = e.error
        except Exception as e:
            error = e
        self._queue.put_nowait(_End(error))


def _assemble[R](
    codec: Codec, type_: str, parts: list[hub_pb2.ReplyPart], end: hub_pb2.ReplyEnd, result: type[R]
) -> Gathered[R]:
    """The gather's result from its parts, in arrival order, and its end."""
    out = [_decoded(codec, type_, p, result) for p in parts]
    failed = sum(1 for part in out if part.error is not None)
    return Gathered(out, end.parts + end.timed_out, failed, end.timed_out)


def _decoded[R](codec: Codec, type_: str, p: hub_pb2.ReplyPart, result: type[R]) -> Part[R]:
    """One target's part: its answer decoded as ``result``, or its failure."""
    value: R | None = None
    error: SnodraError | None = None
    if p.HasField("error"):
        error = _part_error(p.error)
    else:
        try:
            value = codec.decode(p.payload or b"{}", result)
        except DecodeError as e:
            # One owner answering in another shape fails its own part, not the gather.
            text = f"the answer of {p.responder_service}/{p.responder_instance} to '{type_}' does not decode: {e}"
            error = DecodeError(text)
            error.__cause__ = e
    return Part(p.responder_service, p.responder_instance, value, error)


def _part_error(e: hub_pb2.Error) -> HubError:
    """A target's failure as the caller reads it: its code (an unknown one reads as ``HANDLER_ERROR``) and the message
    the target or the hub gave, unchanged; the details only with ``HANDLER_ERROR``."""
    try:
        code = ErrorCode(int(e.code))
    except ValueError:
        code = ErrorCode.HANDLER_ERROR
    detail = no_handler_detail(e.message) if code == ErrorCode.NO_HANDLER else None
    return HubError(code, e.message, bytes(e.details) if code == ErrorCode.HANDLER_ERROR else b"", detail)


def scatter_gather_stream[R](
    sender: Sender,
    query: object,
    result: type[R],
    *,
    max_results: int,
    timeout: float | None,
    priority: int | None,
    headers: Mapping[str, str] | None,
    retry: RetryPolicy | Literal[False] | None,
) -> GatherStream[R]:
    """A scatter-gather of query whose parts are read as they arrive: its request built here, once its options are
    checked, and sent by ``async with``."""
    p = _prepare(sender, query, result, max_results, timeout, priority, headers, retry)
    return GatherStream(sender, p, result, type_name(query))
