"""The webhook signature verifier: the shared secret, the HMAC of the raw body, a rotation, and constant-time checks."""

from __future__ import annotations

import hashlib
import hmac

import pytest
import snodra
from snodra import WEBHOOK_SECRET_HEADER, WEBHOOK_SIGNATURE_HEADER, verify_webhook, webhook_hmac_hex

BODY = b'{"jobId":"j1"}'


def _hmac(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def test_the_header_names() -> None:
    assert WEBHOOK_SECRET_HEADER == "X-Snodra-Webhook-Secret"
    assert WEBHOOK_SIGNATURE_HEADER == "X-Snodra-Signature"


def test_shared_secret_header_verifies() -> None:
    assert verify_webhook("s3cret", None, {"X-Snodra-Webhook-Secret": "s3cret"}, BODY)
    assert not verify_webhook("s3cret", None, {"X-Snodra-Webhook-Secret": "nope"}, BODY)
    assert not verify_webhook("s3cret", None, {"X-Snodra-Webhook-Secret": ""}, BODY), "an empty shared secret"
    assert not verify_webhook("s3cret", None, {}, BODY), "no header"


def test_hmac_signature_verifies_with_and_without_prefix() -> None:
    good = _hmac("s3cret", BODY)
    assert verify_webhook("s3cret", None, {"X-Snodra-Signature": "sha256=" + good}, BODY)
    assert verify_webhook("s3cret", None, {"X-Snodra-Signature": good}, BODY), "the prefix is optional"
    assert verify_webhook("s3cret", None, {"X-Snodra-Signature": "SHA256=" + good.upper()}, BODY), "any case"
    assert verify_webhook("s3cret", None, {"X-Snodra-Signature": good.upper()}, BODY)


def test_previous_secret_verifies_during_a_rotation() -> None:
    signed_with_current = {"X-Snodra-Signature": "sha256=" + _hmac("new-secret", BODY)}
    signed_with_previous = {"X-Snodra-Signature": "sha256=" + _hmac("old-secret", BODY)}
    assert verify_webhook("new-secret", "old-secret", signed_with_current, BODY)
    assert verify_webhook("new-secret", "old-secret", signed_with_previous, BODY)
    assert not verify_webhook("new-secret", None, signed_with_previous, BODY), "only when the previous one is given"
    assert verify_webhook("new-secret", "old-secret", {"X-Snodra-Webhook-Secret": "new-secret"}, BODY)
    assert verify_webhook("new-secret", "old-secret", {"X-Snodra-Webhook-Secret": "old-secret"}, BODY)


def test_empty_secrets_verify_nothing() -> None:
    assert not verify_webhook("", None, {"X-Snodra-Webhook-Secret": ""}, BODY)
    assert not verify_webhook("", "", {"X-Snodra-Webhook-Secret": ""}, BODY)
    assert not verify_webhook("", "", {"X-Snodra-Signature": "sha256=" + _hmac("", BODY)}, BODY), "the empty-key HMAC"
    assert not verify_webhook("", "", {"X-Snodra-Signature": ""}, BODY)


def test_header_names_are_case_insensitive() -> None:
    assert verify_webhook("new-secret", None, {"x-snodra-signature": "sha256=" + _hmac("new-secret", BODY)}, BODY)
    assert verify_webhook("new-secret", "old-secret", {"x-snodra-webhook-secret": "new-secret"}, BODY)
    assert verify_webhook("new-secret", "old-secret", {"X-SNODRA-WEBHOOK-SECRET": "old-secret"}, BODY)


def test_a_wrong_signature_fails() -> None:
    assert not verify_webhook("s", None, {"X-Snodra-Signature": "sha256=" + _hmac("other", BODY)}, BODY), "secret"
    assert not verify_webhook("s", None, {"X-Snodra-Signature": "sha256=" + _hmac("s", b"tampered")}, BODY), "body"
    assert not verify_webhook("s", None, {"X-Snodra-Signature": "sha256=zz"}, BODY), "not hex"
    assert not verify_webhook("s", None, {"X-Snodra-Signature": ""}, BODY), "empty signature"
    assert not verify_webhook("s", None, {"X-Snodra-Signature": "sha256=ünïcode"}, BODY), "not ASCII"
    # A matching shared secret verifies, whatever the signature header says.
    headers = {"X-Snodra-Webhook-Secret": "s", "X-Snodra-Signature": "sha256=00"}
    assert verify_webhook("s", None, headers, BODY)


def test_hmac_hex_matches_a_known_vector() -> None:
    # Computed with the JVM's HmacSHA256 for the secrets and the body of the specification's examples, and the
    # RFC 4231 test case 2.
    assert webhook_hmac_hex("new-secret", BODY) == "f5a90a42010072e43723725916b453ce6d3c409d38cebcc80e0899b420c6e527"
    assert webhook_hmac_hex("old-secret", BODY) == "415789e43ee001b5a2433b9e48b62d7d591a8a306c3eb7efc55921b20490ae9d"
    assert webhook_hmac_hex("", BODY) == "648662a43b6085062599639fbf589c39bacfd8195b933196b10bd04138275d2a"
    assert (
        webhook_hmac_hex("Jefe", b"what do ya want for nothing?")
        == "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    )
    signed = {"X-Snodra-Signature": "sha256=f5a90a42010072e43723725916b453ce6d3c409d38cebcc80e0899b420c6e527"}
    assert verify_webhook("new-secret", None, signed, BODY)


def test_every_comparison_is_constant_time(monkeypatch: pytest.MonkeyPatch) -> None:
    # By code path, not by timing: every comparison of a secret or a signature goes through hmac.compare_digest.
    compared: list[tuple[bytes, bytes]] = []

    def recording(a: bytes, b: bytes) -> bool:
        compared.append((a, b))
        return hmac.compare_digest(a, b)

    monkeypatch.setattr("snodra._webhook._compare", recording)

    assert verify_webhook("s3cret", "old", {"X-Snodra-Webhook-Secret": "s3cret"}, BODY)
    assert compared == [(b"s3cret", b"s3cret")]

    compared.clear()
    good = _hmac("old", BODY)
    assert verify_webhook("s3cret", "old", {"X-Snodra-Signature": "sha256=" + good}, BODY)
    assert compared == [(_hmac("s3cret", BODY).encode(), good.encode()), (good.encode(), good.encode())]

    compared.clear()
    assert not verify_webhook("s3cret", None, {"X-Snodra-Signature": "sha256=ab"}, BODY)
    assert len(compared) == 1, "a short signature is still compared, not refused by its length first"


def test_the_names_are_public() -> None:
    for name in ("WEBHOOK_SECRET_HEADER", "WEBHOOK_SIGNATURE_HEADER", "verify_webhook", "webhook_hmac_hex"):
        assert name in snodra.__all__
