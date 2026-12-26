"""A loopback hub for testing services of one system together.

The hub is a real gRPC server on a free loopback port, so services keep their own ``Connect`` streams, heartbeats and
reconnect: no broker, no container. It routes by the exact message contract the request names (``type`` plus both
version headers), as a hub with its catalogue on does, and it keeps each ``Register``'s ownership and subscription
rules. It is a test helper, not the server: it has no permit queue, no routing-key affinity, no heartbeat eviction, no
stream or subscription duration, no byte caps, no access control and no ``Topology``, and its timers are the request
timeouts only (one deadline per call, not the idle clock of a stream).
"""

from __future__ import annotations

import asyncio
import uuid
from collections import deque
from dataclasses import dataclass, field

import grpc

from snodra._durations import duration_text_ms
from snodra._hubpb import hub_pb2 as pb
from snodra._hubpb import hub_pb2_grpc
from snodra._notice import Notice, NoticeKind
from snodra._versions import PAYLOAD_HEADER, RESPONSE_HEADER, header_version
from snodra.testing._registration import (
    LiveContract,
    LiveEvent,
    Refusal,
    _check_contracts,
    _check_first,
    _check_types,
    _declared,
    _Refused,
    ack,
)

ControlRequest = pb.ControlRequest
"""The hub's processor control, as :meth:`InProcessHub.control` takes it (``hub.proto``'s ``ControlRequest``)."""
ControlResponse = pb.ControlReply
"""Its answer (``hub.proto``'s ``ControlReply``): ``ok``, ``refused`` or ``replay``, under the request's id."""
_Context = grpc.aio.ServicerContext[pb.ClientMessage, pb.ServerMessage]

__all__ = ["ControlRequest", "ControlResponse", "InProcessHub"]

_NOTICE_KINDS = {NoticeKind.DEPRECATED: pb.NOTICE_KIND_DEPRECATED, NoticeKind.INCOMPATIBLE: pb.NOTICE_KIND_INCOMPATIBLE}


@dataclass(eq=False)
class _Session:
    instance: str = ""
    service: str = ""
    contracts: list[LiveContract] = field(default_factory=list)
    events: list[LiveEvent] = field(default_factory=list)
    out: asyncio.Queue[pb.ServerMessage | None] = field(default_factory=asyncio.Queue)
    controls: dict[str, asyncio.Future[ControlResponse]] = field(default_factory=dict)

    def send(self, message: pb.ServerMessage) -> None:
        self.out.put_nowait(message)


def _owner_conflict(contract: LiveContract, other: LiveContract, session: _Session, service: str) -> str | None:
    name, owner = contract.type, session.service
    if contract.kind != other.kind:
        kind = "COMMAND" if other.kind == pb.CONTRACT_KIND_COMMAND else "QUERY"
        return f"type {name} is owned as {kind} by service {owner}"
    if contract.shared != other.shared:
        sharing = "a shared" if other.shared else "an exclusive"
        return f"type {name} is registered as {sharing} query type by service {owner}"
    if not contract.shared and owner != service:
        return f"type {name} is owned by service {owner}"
    if contract.subscription != other.subscription:
        usage = "a subscription type" if other.subscription else "a query type, not a subscription type"
        return f"type {name} is registered by service {owner} as {usage}"
    return None


@dataclass
class _Call:
    """One sender and its still-forwarded targets. State changes never yield to another stream."""

    sender: _Session
    req: pb.Request
    targets: dict[str, _Session]
    calls: dict[str, _Call]
    credit: int
    timer: asyncio.TimerHandle | None = None
    timeout_ms: int = 0
    parts: int = 0
    failed: int = 0
    buffer: deque[pb.ReplyPart] = field(default_factory=deque)

    def close(self, reason: str) -> None:
        self.calls.pop(self.req.id)
        if self.timer:
            self.timer.cancel()
        for id_, target in self.targets.items():
            if self.req.mode != pb.UNARY:
                target.send(pb.ServerMessage(cancel=pb.Cancel(request_id=id_, reason=reason)))
        self.targets.clear()

    def end(self, reason: str, error: pb.Error | None = None, timed_out: int = 0) -> None:
        end = pb.ReplyEnd(request_id=self.req.id, parts=self.parts, failed=self.failed, timed_out=timed_out)
        if error is not None:
            end.error.CopyFrom(error)
            end.error.request_id = self.req.id
        self.sender.send(pb.ServerMessage(end=end))
        self.close(reason)

    def expired(self) -> None:
        error = pb.Error(
            request_id=self.req.id, code=pb.TIMEOUT, message=f"no reply within {duration_text_ms(self.timeout_ms)}"
        )
        if self.req.mode == pb.UNARY:
            self.sender.send(pb.ServerMessage(error=error))
            self.close("deadline")
        elif self.req.mode == pb.SCATTER_GATHER:
            self.end("deadline", timed_out=len(self.targets))
        else:
            self.end("initial result failed", error)

    def reply(self, target: _Session, reply: pb.Reply) -> None:
        id_, mode = reply.request_id, self.req.mode
        if mode == pb.SUBSCRIPTION and id_ != self.req.id + "#0":
            return
        del self.targets[id_]
        if mode == pb.UNARY:
            self.sender.send(pb.ServerMessage(reply=reply))
            self.close("complete")
            return
        part = pb.ReplyPart(payload=reply.payload)
        if reply.HasField("error"):
            if mode != pb.SCATTER_GATHER:
                self.end("initial result failed" if mode == pb.SUBSCRIPTION else "handler failed", reply.error)
                return
            part.error.CopyFrom(reply.error)
            part.error.request_id = self.req.id
            self.failed += 1
        self.identify(part, target)
        if mode == pb.SUBSCRIPTION and self.timer:
            self.timer.cancel()
        self.emit(part)
        if mode == pb.SUBSCRIPTION:
            self.drain()
        elif self.req.max_results and self.parts - self.failed >= self.req.max_results:
            self.end("max results")
        elif not self.targets:
            self.end("complete")

    def identify(self, part: pb.ReplyPart, target: _Session) -> None:
        part.request_id = self.req.id
        part.responder_instance = target.instance
        part.responder_service = target.service

    def emit(self, part: pb.ReplyPart) -> None:
        if self.req.mode == pb.SCATTER_GATHER:
            part.seq = self.parts
        else:
            self.credit -= 1
            if self.req.mode != pb.STREAMING or part.seq == 0:
                part.seq = self.parts + 1  # the hub's own numbering; a handler that streams numbers its own
        self.parts += 1
        self.sender.send(pb.ServerMessage(part=part))

    def part(self, target: _Session, part: pb.ReplyPart) -> None:
        if part.HasField("error"):
            del self.targets[part.request_id]
            self.end(f"target {target.instance} failed", part.error)
            return
        self.identify(part, target)
        if self.req.mode == pb.STREAMING:
            if not self.credit:
                self.end("part without credit", pb.Error(code=pb.INVALID_REQUEST, message="part without credit"))
                return
            self.emit(part)
            if self.req.max_results and self.parts >= self.req.max_results:
                self.end("max results")
        elif len(self.buffer) == 256:
            self.end(
                "subscriber buffer exceeded",
                pb.Error(code=pb.RESOURCE_EXHAUSTED, message="subscriber buffer (256) exceeded"),
            )
        else:
            self.buffer.append(part)
            self.drain()

    def drain(self) -> None:
        while self.parts and self.credit and self.buffer:
            self.emit(self.buffer.popleft())
            if self.req.max_results and self.parts - 1 >= self.req.max_results:
                self.end("max results")
                return
        if not self.targets and not self.buffer:
            self.end("complete")

    def target_end(self, target: _Session, end: pb.ReplyEnd) -> None:
        del self.targets[end.request_id]
        if end.HasField("error"):
            self.end(f"target {target.instance} failed", end.error)
        elif self.req.mode == pb.STREAMING:
            self.end("complete")
        else:
            self.drain()

    def lost(self, session: _Session) -> None:
        if session is self.sender:
            self.close("sender disconnected")
            return
        error = pb.Error(request_id=self.req.id, code=pb.HANDLER_DISCONNECTED, message="handler disconnected")
        for id_, target in list(self.targets.items()):
            if session is not target or id_ not in self.targets:
                continue
            if self.req.mode == pb.SUBSCRIPTION and id_ != self.req.id + "#0":
                del self.targets[id_]
                if not any(k != self.req.id + "#0" for k in self.targets):
                    self.end("handler disconnected", error)
            elif self.req.mode == pb.UNARY:
                self.sender.send(pb.ServerMessage(error=error))
                self.close("handler disconnected")
            else:
                self.reply(session, pb.Reply(request_id=id_, error=error))


class _Router(hub_pb2_grpc.HubServicer):
    def __init__(self) -> None:
        self.id = str(uuid.uuid4())
        self.sessions: dict[str, _Session] = {}
        self.calls: dict[str, _Call] = {}
        self.turn: dict[str, int] = {}
        self.handlers: set[asyncio.Event] = set()

    async def Connect(self, request_iterator: object, context: _Context) -> None:
        session = _Session()
        done = asyncio.Event()
        self.handlers.add(done)
        reader = asyncio.create_task(self._read(session, context))
        try:
            while (frame := await session.out.get()) is not None:
                try:
                    await context.write(frame)
                except Exception:  # the client's transport is gone; its reader ends it too
                    return
            if session.instance and self.sessions.get(session.instance) is not session:
                return  # a newer stream of this instance replaced it: the reader below is cancelled in finally
            await reader
        finally:
            reader.cancel()
            self.remove(session)
            try:
                await asyncio.gather(reader, return_exceptions=True)
            finally:
                self.handlers.discard(done)
                done.set()

    async def _read(self, session: _Session, context: _Context) -> None:
        try:
            while isinstance(m := await context.read(), pb.ClientMessage):
                if session.instance and self.sessions.get(session.instance) is not session:
                    return
                refusal = _check_first(m) if not session.instance else None
                if not refusal and m.HasField("register"):
                    refusal = self.register(session, m.register)
                if refusal:
                    context.set_code(grpc.StatusCode[refusal[0]])
                    context.set_details(refusal[1])
                    return
                self.frame(session, m)
            if not session.instance:
                context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
                context.set_details("first message must be Register")
        finally:
            session.out.put_nowait(None)

    def register(self, session: _Session, r: pb.Register) -> Refusal | None:
        try:
            contracts, events = _declared(r)
        except _Refused as exc:
            return exc.refusal
        live = list(self.sessions.values())
        if refusal := _check_types(r) or _check_contracts(r, contracts, events, live):
            return refusal
        service = session.service or r.service_name
        for contract in contracts:
            for owner in live:
                for other in owner.contracts:
                    if other.type == contract.type and (reason := _owner_conflict(contract, other, owner, service)):
                        return "ALREADY_EXISTS", reason
        if not session.instance:
            session.instance, session.service = r.instance_id, service
            if old := self.sessions.get(session.instance):
                self.remove(old)
                old.out.put_nowait(None)
        session.contracts, session.events = contracts, events
        self.sessions[session.instance] = session
        session.send(pb.ServerMessage(register_ack=ack(self.id)))
        return None

    def remove(self, session: _Session) -> None:
        if self.sessions.get(session.instance) is not session:
            return
        del self.sessions[session.instance]
        for future in session.controls.values():
            if not future.done():
                future.set_exception(ConnectionError(f"instance {session.instance} disconnected"))
        for call in list(self.calls.values()):
            call.lost(session)

    def frame(self, session: _Session, m: pb.ClientMessage) -> None:
        match m.WhichOneof("message"):
            case "heartbeat":
                session.send(pb.ServerMessage(heartbeat=m.heartbeat))
            case "request":
                self.request(session, m.request)
            case "reply":
                if call := self.target(session, m.reply.request_id, unary=True):
                    call.reply(session, m.reply)
            case "part":
                if call := self.target(session, m.part.request_id, unary=False):
                    call.part(session, m.part)
            case "end":
                if call := self.target(session, m.end.request_id, unary=False):
                    call.target_end(session, m.end)
            case "control_reply":
                if (f := session.controls.get(m.control_reply.control_id)) and not f.done():
                    f.set_result(m.control_reply)
            case "cancel":
                call = self.calls.get(m.cancel.request_id)
                if call and call.sender is session and call.req.mode != pb.UNARY:
                    call.close(m.cancel.reason)
            case "flow":
                call = self.calls.get(m.flow.request_id)
                if call and call.sender is session and m.flow.credits:
                    call.credit += m.flow.credits
                    if call.req.mode == pb.SUBSCRIPTION:
                        call.drain()
                    elif call.req.mode == pb.STREAMING:
                        for id_, target in call.targets.items():
                            target.send(pb.ServerMessage(flow=pb.Flow(request_id=id_, credits=m.flow.credits)))

    def target(self, session: _Session, id_: str, *, unary: bool) -> _Call | None:
        direct = self.calls.get(id_)
        if unary and direct and direct.req.mode == pb.UNARY and direct.targets.get(id_) is session:
            return direct
        parent, _, suffix = id_.rpartition("#")
        call = self.calls.get(parent)
        if not call or call.targets.get(id_) is not session:
            return None
        if not unary and (call.req.mode not in (pb.SUBSCRIPTION, pb.STREAMING) or suffix == "0"):
            return None
        return call

    def pending(self, id_: str) -> bool:
        if id_ in self.calls:
            return True
        parent, _, suffix = id_.rpartition("#")
        call = self.calls.get(parent)
        return bool(call and id_ in call.targets and (call.req.mode != pb.SUBSCRIPTION or suffix == "0"))

    def request(self, sender: _Session, req: pb.Request) -> None:
        def invalid(text: str) -> None:
            sender.send(
                pb.ServerMessage(
                    error=pb.Error(request_id=req.id, code=pb.INVALID_REQUEST, message=f"invalid request: {text}")
                )
            )

        if not req.id:
            invalid("missing id")
            return
        if not req.type or req.kind not in (pb.QUERY, pb.COMMAND):
            invalid("missing kind or type")
            return
        mode = req.mode
        if mode not in (pb.UNARY, pb.SCATTER_GATHER, pb.STREAMING, pb.SUBSCRIPTION):
            invalid(f"unknown request mode {req.mode}")
            return
        label = {
            pb.UNARY: "unary",
            pb.SCATTER_GATHER: "scatter_gather",
            pb.STREAMING: "streaming",
            pb.SUBSCRIPTION: "subscription",
        }[mode]
        if req.kind != pb.QUERY and mode != pb.UNARY:
            invalid(f"{req.type} is a command; {label} is for queries")
            return
        versions = []
        for header in (PAYLOAD_HEADER, RESPONSE_HEADER):
            version = header_version(req.headers, header)
            if version is None:
                invalid(f"{header} must be a positive integer")
                return
            versions.append(version)
        live = [(s, c) for s in self.sessions.values() for c in s.contracts if c.type == req.type]
        matches = [(s, c) for s, c in live if (c.payload_version, c.response_version) == tuple(versions)]
        if not matches:
            reason = f"no handler registered for type {req.type}"
            if live:
                pairs = sorted({(c.payload_version, c.response_version) for _, c in live})
                choices = ", ".join(f"(payload {p}, response {r})" for p, r in pairs)
                reason = f"no handler for {req.type} (payload {versions[0]}, response {versions[1]}); live: {choices}"
            sender.send(pb.ServerMessage(error=pb.Error(request_id=req.id, code=pb.NO_HANDLER, message=reason)))
            return
        contract = matches[0][1]
        if mode != pb.UNARY and contract.kind != pb.CONTRACT_KIND_QUERY:
            invalid(f"{req.type} is a command; {label} is for queries")
            return
        if contract.subscription != (mode == pb.SUBSCRIPTION):
            invalid(
                f"{req.type} is a subscription type; {label} is not for it"
                if contract.subscription
                else f"{req.type} is not a subscription type (Register.subscription_query_types); "
                f"{label} is for subscription types only"
            )
            return
        owners = sorted((s for s, _ in matches), key=lambda s: (s.service, s.instance))
        turn = self.turn.get(req.type, 0)
        selected = owners[turn % len(owners)]
        if mode == pb.UNARY:
            targets = {req.id: selected}
        elif mode == pb.STREAMING:
            targets = {req.id + "#1": selected}
        else:
            targets = {f"{req.id}#{i}": s for i, s in enumerate(owners, start=int(mode == pb.SUBSCRIPTION))}
            if mode == pb.SUBSCRIPTION:
                targets[req.id + "#0"] = selected
        if self.pending(req.id) or any(self.pending(id_) for id_ in targets):
            invalid("duplicate id")
            return
        if mode != pb.SCATTER_GATHER:
            self.turn[req.type] = turn + 1
        call = _Call(sender, req, targets, self.calls, req.initial_credit or 64)
        self.calls[req.id] = call
        if mode != pb.STREAMING:
            call.timeout_ms = min(req.timeout_ms or 5000, 60_000)
            call.timer = asyncio.get_running_loop().call_later(call.timeout_ms / 1000, call.expired)
        for id_, target in targets.items():
            forward = pb.ServerMessage(request=req)
            r = forward.request
            r.id = id_
            if mode == pb.SCATTER_GATHER or (mode == pb.SUBSCRIPTION and id_ == req.id + "#0"):
                r.mode = pb.UNARY
            if mode != pb.UNARY:
                r.initial_credit = call.credit if mode == pb.STREAMING else 0
                r.max_results = 0
            target.send(forward)


class InProcessHub:
    """An async context manager serving Hub.Connect on a free loopback port.

    Use ``address`` in each app's hub list and await ``app.ready()`` before sending.
    Routes by exact message contract. This fixture is not the server: no permit
    queue, routing-key affinity, heartbeat eviction, stream or subscription
    duration, byte caps, access control or topology discovery; the catalogue is
    always on, so a contract-less ``Register`` needs the scripted fake hub instead.
    ``notify`` sends a hub notice to one instance.
    """

    address: str

    def __init__(self) -> None:
        self.address = ""
        self._router = _Router()
        self._server: grpc.aio.Server | None = None

    async def __aenter__(self) -> InProcessHub:
        if self._server is not None:
            raise RuntimeError("hub is already running")
        self._router = _Router()  # a fresh identity and no state of an earlier block
        server = grpc.aio.server(options=[("grpc.so_reuseport", 0)])
        hub_pb2_grpc.add_HubServicer_to_server(self._router, server)  # type: ignore[no-untyped-call]
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        self.address = f"127.0.0.1:{port}"
        self._server = server
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._server is None:
            raise RuntimeError("hub is not running")
        await self._server.stop(None)
        await asyncio.gather(*(event.wait() for event in self._router.handlers))
        self._server = None
        self.address = ""

    def registered(self) -> list[str]:
        """A sorted snapshot of the connected instance ids."""
        return sorted(self._router.sessions)

    def notify(self, instance_id: str, notice: Notice) -> None:
        """Send notice to one instance, as a hub with the snodra-catalog add-on does when a contract the instance uses
        is deprecated or incompatible (see ``App(on_notice=...)``); this hub sends none by itself. ``notice.hub_id`` is
        ignored (the instance names this hub), ``retire_at`` None is no retirement date and
        :attr:`~snodra.NoticeKind.UNKNOWN` is sent as ``NOTICE_KIND_UNSPECIFIED``. Raises ConnectionError if the
        instance is absent."""
        session = self._router.sessions.get(instance_id)
        if session is None:
            raise ConnectionError(f"instance {instance_id} is not registered")
        wire = pb.Notice(
            kind=_NOTICE_KINDS.get(notice.kind, pb.NOTICE_KIND_UNSPECIFIED),
            type=notice.type,
            payload_version=notice.payload_version,
            response_version=notice.response_version,
            event=notice.event,
            message=notice.message,
        )
        if notice.retire_at is not None:
            wire.retire_at_ms = round(notice.retire_at.timestamp() * 1000)
        session.send(pb.ServerMessage(notice=wire))

    async def control(self, instance_id: str, request: ControlRequest) -> ControlResponse:
        """Send a processor control to one instance, raising ConnectionError if it is absent or leaves.

        A blank control id gets a UUID. The wait is bounded to 10 seconds (120 for reset execute).
        """
        session = self._router.sessions.get(instance_id)
        if session is None:
            raise ConnectionError(f"instance {instance_id} is not registered")
        frame = pb.ServerMessage(control=request)
        id_ = request.control_id or str(uuid.uuid4())
        if id_ in session.controls:
            raise ValueError(f"control {id_} is already pending")
        frame.control.control_id = id_
        future: asyncio.Future[ControlResponse] = asyncio.get_running_loop().create_future()
        session.controls[id_] = future
        session.send(frame)
        try:
            async with asyncio.timeout(120 if request.HasField("reset_execute") else 10):
                return await future
        finally:
            del session.controls[id_]
