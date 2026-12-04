"""How an instance authenticates to its hubs, and the health of that credential.

Read by :attr:`snodra.App.auth_status`, cheap enough for a health endpoint: it reads counters and the pair the
certificate files hold now, and holds no token, secret or key. See
https://snodra.damoreira.com/docs/library-authors/protocol/ ("Credentials").
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AuthStatus:
    """The credential an instance presents to its hubs.

    ``kind`` is ``"none"``, ``"token"`` (a static token or a token file), ``"jwt"`` (an access token from a token
    endpoint or a :class:`~snodra.TokenSource`) or ``"certificate"`` (a client certificate). For a JWT,
    ``token_expires_at`` is when the access token the streams register with ends (None before the first fetch and while
    a token a hub refused is not renewed yet), ``last_token_error`` why the last fetch failed (None when it gave a
    token), and ``token_fetches`` how many fetches ended, with a token or a failure (one cancelled before its source
    answered is not counted).
    ``credentials_refreshes_sent`` counts the ``ClientMessage.credentials`` written to registered streams, over every
    hub. For a client certificate, ``certificate_fingerprint`` is the first 8 hex characters of the leaf's SHA-256 (what
    the hub shows too), ``certificate_not_after`` its end, and ``certificate_rotations`` the renewed pairs adopted since
    start.
    """

    kind: str
    token_expires_at: float | None = None
    last_token_error: str | None = None
    token_fetches: int = 0
    credentials_refreshes_sent: int = 0
    certificate_fingerprint: str | None = None
    certificate_not_after: float | None = None
    certificate_rotations: int = 0
