from __future__ import annotations

import hashlib
import hmac
import secrets
import time
from dataclasses import dataclass
from typing import Callable

import jwt
from fastapi import Depends, Header, Query, Request

from app.config import get_settings
from app.errors import AppError

VALID_ROLES = {"customer", "restaurant", "rider", "admin"}


@dataclass(frozen=True)
class Actor:
    id: str
    role: str
    email: str | None = None


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 100_000)
    return f"pbkdf2_sha256$100000${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iter_str, salt_hex, digest_hex = stored_hash.split("$")
        if algo != "pbkdf2_sha256":
            return False
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(digest_hex)
        computed = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(iter_str))
        return hmac.compare_digest(computed, expected)
    except Exception:
        return False


def create_access_token(actor_id: str, role: str, email: str | None = None) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    settings = get_settings()
    now = int(time.time())
    payload = {
        "sub": actor_id,
        "role": role,
        "iat": now,
        "exp": now + settings.jwt_expire_minutes * 60,
    }
    if email:
        payload["email"] = email
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> Actor:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired")
    except jwt.InvalidTokenError:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token")

    role = payload.get("role")
    sub = payload.get("sub")
    if role not in VALID_ROLES or not isinstance(sub, str) or not sub:
        raise AppError(401, "INVALID_TOKEN", "Token payload is invalid")
    return Actor(id=sub, role=role, email=payload.get("email"))


def extract_token(authorization: str | None, token_query: str | None = None) -> str:
    if authorization:
        parts = authorization.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise AppError(401, "INVALID_AUTH_HEADER", "Authorization header must be 'Bearer <token>'")
    if token_query and token_query.strip():
        return token_query.strip()
    raise AppError(401, "AUTHENTICATION_REQUIRED", "Missing bearer authentication token")


def get_current_actor(
    authorization: str | None = Header(default=None, alias="Authorization"),
) -> Actor:
    token = extract_token(authorization)
    return decode_access_token(token)


def get_stream_actor(
    authorization: str | None = Header(default=None, alias="Authorization"),
    token: str | None = Query(default=None),
) -> Actor:
    raw = extract_token(authorization, token)
    return decode_access_token(raw)


def require_roles(*allowed_roles: str) -> Callable[..., Actor]:
    allowed = set(allowed_roles)

    def _checker(actor: Actor = Depends(get_current_actor)) -> Actor:
        if actor.role not in allowed:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not allowed to access this resource",
                {"required_roles": sorted(allowed)},
            )
        return actor

    return _checker


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def verify_webhook_signature(
    header_value: str | None,
    raw_body: bytes,
    secret: str,
    tolerance_seconds: int = 300,
    now_ts: int | None = None,
) -> int:
    """Verify X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>.

    Returns the verified unix timestamp.
    """
    if not header_value:
        raise AppError(401, "MISSING_WEBHOOK_SIGNATURE", "Missing X-Signature header")

    parsed: dict[str, list[str]] = {}
    for item in header_value.split(","):
        if "=" not in item:
            continue
        k, v = item.split("=", 1)
        parsed.setdefault(k.strip(), []).append(v.strip())

    timestamps = parsed.get("t")
    signatures = parsed.get("v1")
    if not timestamps or not signatures:
        raise AppError(
            401,
            "MALFORMED_WEBHOOK_SIGNATURE",
            "X-Signature must contain 't=<unix>' and 'v1=<hex_hmac>'",
        )

    try:
        ts = int(timestamps[0])
    except ValueError:
        raise AppError(401, "MALFORMED_WEBHOOK_SIGNATURE", "Webhook timestamp 't' must be an integer")

    now = int(time.time()) if now_ts is None else int(now_ts)
    if abs(now - ts) > tolerance_seconds:
        raise AppError(
            401,
            "WEBHOOK_TIMESTAMP_OUT_OF_RANGE",
            "Webhook timestamp is outside the allowed replay tolerance window",
            {"tolerance_seconds": tolerance_seconds, "timestamp": ts, "server_time": now},
        )

    expected = compute_webhook_signature(secret, ts, raw_body)
    if not any(hmac.compare_digest(expected, sig.lower()) for sig in signatures):
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Webhook HMAC signature verification failed")

    return ts
