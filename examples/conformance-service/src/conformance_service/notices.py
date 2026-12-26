"""The hub notices this instance received, for ``conformance.View``."""

from __future__ import annotations

import threading
from collections import deque
from typing import Final

from snodra import Notice

from conformance_service.messages import NoticeView

MAX_NOTICES: Final = 16
"""How many hub notices ``conformance.View`` lists: the newest."""


class Notices:
    """Keeps the newest hub notices; :meth:`keep` is the app's ``on_notice`` callback, which runs on the library's
    notice thread, so the list is read under a lock."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._received: deque[Notice] = deque(maxlen=MAX_NOTICES)

    def keep(self, notice: Notice) -> None:
        with self._lock:
            self._received.append(notice)

    def view(self) -> list[NoticeView]:
        """The notices kept, oldest first, as ``conformance.View`` lists them."""
        with self._lock:
            received = list(self._received)
        return [
            NoticeView(n.kind.value, n.type, n.payload_version, n.response_version, n.event, n.message)
            for n in received
        ]
