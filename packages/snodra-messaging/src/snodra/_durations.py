"""How every error and log text writes a duration (protocol.md, Durations in texts)."""

from __future__ import annotations

import math
from typing import Final

_UNITS: Final = (("d", 86_400_000), ("h", 3_600_000), ("m", 60_000), ("s", 1_000))


def duration_text_ms(millis: int | float) -> str:
    """``millis`` (whole milliseconds, truncated toward zero) as ``300ms``, ``5s``, ``2m``, ``90s`` or ``1d``.

    Zero and anything below 1 ms is ``0ms``."""
    total = int(millis)
    if total == 0:
        return "0ms"
    sign = "-" if total < 0 else ""
    total = abs(total)
    for unit, size in _UNITS:
        if total % size == 0:
            return f"{sign}{total // size}{unit}"
    return f"{sign}{total}ms"


def duration_text(seconds: float) -> str:
    """``seconds`` as ``duration_text_ms`` writes it: truncated to whole milliseconds (``0.0004`` is ``0ms``)."""
    return duration_text_ms(math.trunc(seconds * 1000 + (1e-9 if seconds >= 0 else -1e-9)))
