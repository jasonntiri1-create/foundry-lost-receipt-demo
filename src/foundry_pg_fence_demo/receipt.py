"""Receipt-v1 canonicalization, signing, append retry, and verification."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from typing import Any


def canonical_bytes(value: dict[str, Any]) -> bytes:
    import rfc8785
    return rfc8785.dumps(value)



@dataclass
class ReceiptSigner:
    private_key: Any

    @classmethod
    def generate(cls) -> "ReceiptSigner":
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        return cls(Ed25519PrivateKey.generate())

    @classmethod
    def from_seed(cls, seed: bytes) -> "ReceiptSigner":
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        return cls(Ed25519PrivateKey.from_private_bytes(seed))

    def seed(self) -> bytes:
        from cryptography.hazmat.primitives import serialization
        return self.private_key.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
        )

    def sign(self, value: bytes) -> bytes:
        return self.private_key.sign(value)

    def public_bytes(self) -> bytes:
        from cryptography.hazmat.primitives import serialization
        return self.private_key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)


def receipt_payload(*, grant_id: str, verdict: str, previous_seq: int, previous_hash: bytes,
                    marker: str, observed: dict[str, Any]) -> dict[str, Any]:
    # No patient/resource identifiers are put into a receipt or HTTP body.
    return {
        "receipt_version": "receipt_v1",
        "grant_id": grant_id,
        "verdict": verdict,
        "previous_seq": previous_seq,
        "previous_hash": previous_hash.hex(),
        "marker": marker,
        "observed": observed,
    }


def verify_rows(rows: list[tuple[Any, ...]], public_key_bytes: bytes,
                trusted_head: tuple[int, bytes] | None = None) -> dict[str, Any]:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    key = Ed25519PublicKey.from_public_bytes(public_key_bytes)
    previous_seq = 0
    previous_hash = bytes(32)
    seen: set[int] = set()
    for row in rows:
        seq, _grant, verdict, prev, receipt_hash, raw, signature = row
        seq = int(seq); prev = bytes(prev); receipt_hash = bytes(receipt_hash); raw = bytes(raw)
        if seq in seen or seq != previous_seq + 1:
            raise ValueError(f"receipt chain sequence gap/reorder at {seq}")
        if prev != previous_hash:
            raise ValueError(f"receipt chain previous hash mismatch at {seq}")
        if hashlib.sha256(raw).digest() != receipt_hash:
            raise ValueError(f"receipt tamper at {seq}")
        key.verify(bytes(signature), raw)
        try:
            import rfc8785
            obj = json.loads(raw.decode("utf-8"))
            expected = rfc8785.dumps(obj)
            expected = expected if isinstance(expected, bytes) else expected.encode()
        except Exception as exc:
            raise ValueError(f"receipt canonicalization failure at {seq}") from exc
        if (obj.get("receipt_version") != "receipt_v1" or obj.get("grant_id") != str(_grant)
            or obj.get("verdict") != verdict or obj.get("previous_seq") != seq - 1
            or obj.get("previous_hash") != prev.hex()):
            raise ValueError(f"signed envelope mismatch at {seq}")
        if expected != raw:
            raise ValueError(f"receipt bytes are not RFC8785 canonical at {seq}")
        seen.add(seq); previous_seq = seq; previous_hash = receipt_hash
    if trusted_head is not None and (previous_seq, previous_hash) != trusted_head:
        raise ValueError("trusted head mismatch; tail truncation or wrong chain")
    return {"verified": True, "count": len(rows), "last_seq": previous_seq, "last_hash": previous_hash.hex(),
            "trusted_head_checked": trusted_head is not None}
