"""HMAC-SHA256 decision tokens bound to workflow, version, action, actor, and role."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from typing import Callable, Dict, Optional


VALID_ACTIONS = {"approve", "reject"}

ROLE_PERMISSIONS = {
    "requester": {"workflow:create", "workflow:read"},
    "approver": {"workflow:read", "workflow:approve", "workflow:reject"},
    "admin": {
        "workflow:create",
        "workflow:read",
        "workflow:approve",
        "workflow:reject",
        "workflow:dispatch",
        "workflow:replay",
    },
}


def generate_ephemeral_secret() -> str:
    """Generate a process-local CSPRNG secret when RELAYDESK_SECRET is unset."""
    return secrets.token_hex(32)


def has_permission(role: str, permission: str) -> bool:
    return permission in ROLE_PERMISSIONS.get(role.lower().strip(), set())


def sign_payload(payload: bytes, *, secret: str) -> str:
    if not secret:
        raise ValueError("signing_secret_required")
    return hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()


def verify_signature(payload: bytes, signature: str, *, secret: str) -> bool:
    if not secret or not signature:
        return False
    expected = sign_payload(payload, secret=secret)
    return hmac.compare_digest(expected, signature.strip().lower())


def mint_decision_token(
    workflow_id: str,
    version: int,
    action: str,
    actor: str,
    role: str,
    *,
    secret: str,
    ttl_seconds: int = 900,
    clock: Optional[Callable[[], float]] = None,
) -> str:
    if not secret:
        raise ValueError("signing_secret_required")
    act = action.lower().strip()
    if act not in VALID_ACTIONS:
        raise ValueError("invalid_action")
    now = int((clock or time.time)())
    claims = {
        "wf": workflow_id,
        "ver": int(version),
        "action": act,
        "actor": actor.strip(),
        "role": role.lower().strip(),
        "exp": now + int(ttl_seconds),
    }
    raw = json.dumps(claims, separators=(",", ":"), sort_keys=True).encode("utf-8")
    body = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    sig = sign_payload(body.encode("ascii"), secret=secret)
    return f"{body}.{sig}"


def verify_decision_token(
    token: str,
    *,
    secret: str,
    expected_workflow_id: str,
    expected_version: int,
    expected_action: str,
    expected_actor: str,
    expected_role: str,
    clock: Optional[Callable[[], float]] = None,
) -> Dict[str, object]:
    if not secret:
        raise ValueError("signing_secret_required")
    if not token or not token.strip():
        raise ValueError("token_required")
    if not token.isascii() or token.count(".") != 1:
        raise ValueError("malformed_token")
    body, sig = token.split(".", 1)
    if not verify_signature(body.encode("ascii"), sig, secret=secret):
        raise ValueError("invalid_signature")
    padded = body + "=" * (-len(body) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except Exception as exc:
        raise ValueError("malformed_token_claims") from exc

    now = int((clock or time.time)())
    if int(claims.get("exp", 0)) <= now:
        raise ValueError("token_expired")
    if claims.get("wf") != expected_workflow_id:
        raise ValueError("workflow_mismatch")
    if int(claims.get("ver", -1)) != int(expected_version):
        raise ValueError("version_mismatch")
    if str(claims.get("action", "")).lower().strip() != expected_action.lower().strip():
        raise ValueError("action_mismatch")
    if str(claims.get("actor", "")).strip() != expected_actor.strip():
        raise ValueError("actor_mismatch")
    if str(claims.get("role", "")).lower().strip() != expected_role.lower().strip():
        raise ValueError("role_mismatch")
    return claims
