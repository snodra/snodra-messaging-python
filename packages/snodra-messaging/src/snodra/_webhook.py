"""Verifying a partner's webhook request against a shared secret.

A partner proves a request is its own in one of two headers:

- **shared secret**: ``X-Snodra-Webhook-Secret`` holds the secret itself;
- **HMAC**: ``X-Snodra-Signature`` holds ``sha256=<hex>``, the HMAC-SHA256 of the raw body keyed by the secret (the
  ``sha256=`` prefix is optional and the case of the hex does not matter).

Either header, matching the current secret or, during a rotation, the previous one, verifies the request. Header names
are case-insensitive. Every comparison is constant time (:func:`hmac.compare_digest` on the UTF-8 bytes). Empty secrets
are ignored: a service with none configured verifies nothing.

Verify the **raw** body bytes, before parsing them.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Callable, Mapping
from typing import Final

WEBHOOK_SECRET_HEADER: Final = "X-Snodra-Webhook-Secret"
"""The header that carries the shared secret itself."""

WEBHOOK_SIGNATURE_HEADER: Final = "X-Snodra-Signature"
"""The header that carries ``sha256=<hex>``, the HMAC-SHA256 of the raw body keyed by the secret."""

_PREFIX: Final = "sha256="

_compare: Callable[[bytes, bytes], bool] = hmac.compare_digest
"""The one comparison of a secret or a signature: constant time."""


def webhook_hmac_hex(secret: str, body: bytes) -> str:
    """The HMAC-SHA256 of ``body`` keyed by ``secret`` (its UTF-8 bytes), lower-case hex: what a partner sends in
    ``X-Snodra-Signature``, with or without the ``sha256=`` prefix. ``ValueError`` for an empty secret: it signs
    nothing (and :func:`verify_webhook` ignores one)."""
    if not secret:
        raise ValueError("an empty webhook secret signs nothing")
    return hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def verify_webhook(secret: str, previous_secret: str | None, headers: Mapping[str, str], body: bytes) -> bool:
    """Whether ``headers`` prove the request with ``body`` comes from the partner that holds ``secret`` or, during a
    rotation, ``previous_secret`` (``None`` or ``""`` for none).

    ``X-Snodra-Webhook-Secret`` verifies when it equals one of the secrets; otherwise ``X-Snodra-Signature`` verifies
    when it is the HMAC-SHA256 of ``body`` under one of them (:func:`webhook_hmac_hex`, ``sha256=`` optional, hex in
    either case). Header names are case-insensitive (a plain ``dict`` or a web framework's headers both do), the
    comparisons are constant time, and an empty secret verifies nothing. ``body`` is the raw request body, before any
    parsing.
    """
    secrets = [s for s in (secret, previous_secret) if s]
    shared = _header(headers, WEBHOOK_SECRET_HEADER)
    if shared:
        given_secret = shared.encode("utf-8")
        if any(_compare(s.encode("utf-8"), given_secret) for s in secrets):
            return True
    signature = _header(headers, WEBHOOK_SIGNATURE_HEADER)
    if signature:
        hex_part = signature[len(_PREFIX) :] if signature[: len(_PREFIX)].lower() == _PREFIX else signature
        given = hex_part.lower().encode("utf-8")
        return any(_compare(webhook_hmac_hex(s, body).encode("ascii"), given) for s in secrets)
    return False


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """The first value of the header ``name``, whatever the case of the names in ``headers``."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


__all__ = ["WEBHOOK_SECRET_HEADER", "WEBHOOK_SIGNATURE_HEADER", "verify_webhook", "webhook_hmac_hex"]
