"""How a saga command failure is classified, and how its failure notice is dispatched locally.

The relay owns the retry table: a transient failure is retried with the command's backoff, a permanent one records the
failure and its pending notice at once. The notice is the local event :class:`SagaCommandFailed`; it goes to the
service's ordinary handlers and to the saga that sent the command, never to the event store.

The notice goes through :class:`snodra._local_dispatch.LocalEventDispatcher`, the one local dispatch.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#retries-and-failures.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass

from snodra._codec import Codec
from snodra._errors import (
    DecodeError,
    ErrorCode,
    HandlerError,
    HubError,
    InvalidRequest,
    NeverSent,
    OutcomeUnknown,
    SnodraError,
    is_retryable,
    is_unknown_outcome,
)
from snodra._events import EventHeaders
from snodra._local_dispatch import LocalEventDispatcher, LocalOutcome
from snodra._messages import type_version
from snodra._saga import COMMAND_FAILED_TYPE, SagaCommandFailed
from snodra._telemetry import NoTelemetry, Telemetry

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Classification:
    """What one failed command attempt means to the relay."""

    transient: bool
    reason: str
    message: str


def classify(error: BaseException) -> Classification:
    """The outcome table of the reference libraries for one failed command attempt."""
    message = _text(error)
    if isinstance(error, NeverSent | OutcomeUnknown):
        return Classification(True, "EXHAUSTED", message)
    if isinstance(error, HubError):
        if error.code in (ErrorCode.TIMEOUT, ErrorCode.HANDLER_DISCONNECTED, ErrorCode.RESOURCE_EXHAUSTED):
            return Classification(True, "EXHAUSTED", message)
        if error.code is ErrorCode.NO_HANDLER:
            # The local sender's NO_HANDLER is permanent; a hub's is a redeploy in progress. The relay marks a local
            # one itself before it reaches here; a HubError comes from a hub or a local handler and is retryable.
            return Classification(True, "EXHAUSTED", message)
        if error.code in (ErrorCode.UNAUTHENTICATED, ErrorCode.PERMISSION_DENIED):
            return Classification(False, "DENIED", message)
        if error.code is ErrorCode.INVALID_REQUEST:
            return Classification(False, "INVALID", message)
        if error.code is ErrorCode.HANDLER_ERROR:
            if is_retryable(error):
                return Classification(True, "EXHAUSTED", message)
            if is_unknown_outcome(error):
                return Classification(False, "UNKNOWN_OUTCOME", message)
            return Classification(False, "FAILED", message)
        if error.code is ErrorCode.CANCELLED:
            return Classification(False, "FAILED", message)
        return Classification(False, "FAILED", message)
    if isinstance(error, HandlerError):
        if is_retryable(error):
            return Classification(True, "EXHAUSTED", message)
        if is_unknown_outcome(error):
            return Classification(False, "UNKNOWN_OUTCOME", message)
        return Classification(False, "FAILED", message)
    if is_retryable(error):
        return Classification(True, "EXHAUSTED", message)
    if is_unknown_outcome(error):
        return Classification(False, "UNKNOWN_OUTCOME", message)
    if isinstance(error, InvalidRequest | DecodeError | ValueError):
        return Classification(False, "INVALID", message)
    if isinstance(error, SnodraError):
        # The sender's own storage or transport failed: a transient failure of the sender.
        return Classification(True, "EXHAUSTED", message)
    return Classification(True, "EXHAUSTED", message)


def _text(error: BaseException) -> str:
    text = str(error).strip() or type(error).__name__
    return text[:2000]


class NoticeDispatcher:
    """Runs a failure notice through the local dispatch (the ordinary handlers, then the saga runtime), once per notice
    id."""

    def __init__(self, *, local: LocalEventDispatcher, codec: Codec, telemetry: Telemetry | None = None) -> None:
        self._local = local
        self._codec = codec
        self._telemetry: Telemetry = NoTelemetry() if telemetry is None else telemetry

    async def dispatch(self, notice: SagaCommandFailed, command_headers: Mapping[str, str]) -> bool:
        """Delivers the notice; true when it is settled (the relay clears it), and a raise when it could not be
        delivered (the relay retries it). Duplicate delivery is harmless.

        A notice that nothing in this service handles (no ordinary handler and no saga type with a handler for it), or
        that no live saga instance took and no ordinary handler handles, is logged at error, counted
        (``Telemetry.saga_command_failure``) and settled at once: a retry would find nothing either. The ordinary
        handlers' markers are ``processor:<processor>:failed:<sagaId>:<seq>``."""
        headers = dict(command_headers)
        headers[EventHeaders.ID] = notice.notice_id
        headers[EventHeaders.TYPE] = COMMAND_FAILED_TYPE
        headers[EventHeaders.SCHEMA_VERSION] = str(type_version(notice))
        headers[EventHeaders.CORRELATION_ID] = headers.get("correlation-id") or notice.notice_id
        try:
            outcome = await self._local.dispatch(
                notice.notice_id, COMMAND_FAILED_TYPE, self._codec.encode(notice), headers
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("the saga failure notice %s of the saga %s failed", notice.notice_id, notice.saga_id)
            raise
        if outcome in (LocalOutcome.NO_INTEREST, LocalOutcome.UNCLAIMED):
            self._telemetry.saga_command_failure(notice.command_type, notice.reason)
        if outcome is LocalOutcome.NO_INTEREST:
            log.error(
                "Saga %s command %s (%s) failed with %s and nothing in this service handles SagaCommandFailed (no saga "
                "type with a handler for it, no ordinary handler): %s",
                notice.saga_id,
                notice.idempotency_key,
                notice.command_type,
                notice.reason,
                notice.message,
            )
        elif outcome is LocalOutcome.UNCLAIMED:
            log.error(
                "Saga %s command %s (%s) failed with %s and no live instance of a saga took it (the saga ended or no "
                "longer associates with %s), and no ordinary handler handles it: %s",
                notice.saga_id,
                notice.idempotency_key,
                notice.command_type,
                notice.reason,
                notice.saga_id,
                notice.message,
            )
        return True


__all__ = ["Classification", "NoticeDispatcher", "classify"]
