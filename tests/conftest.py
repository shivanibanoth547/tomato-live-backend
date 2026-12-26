from __future__ import annotations

import json
import time
import uuid
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from app.config import Settings
from app.main import create_app
from app.security import compute_webhook_signature

TEST_WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = dict(
        database_path=str(tmp_path / f"tomato_{uuid.uuid4().hex[:8]}.db"),
        redis_url="",
        jwt_secret="test-secret-key-for-tomato-live-32-bytes!",
        enable_eval_hooks=True,
        payment_webhook_secret=TEST_WEBHOOK_SECRET,
        webhook_tolerance_seconds=300,
        enable_background_workers=False,  # tests step deterministically unless explicitly testing background loop
        rate_limit_enabled=True,
        rate_limit_default_per_minute=2000,
        rate_limit_ping_per_minute=10000,
        rate_limit_eval_per_minute=2000,
        offer_ttl_seconds=30,
        rider_offline_seconds=60,
        batching_enabled=True,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def sign_webhook(raw_body: bytes, secret: str = TEST_WEBHOOK_SECRET, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    sig = compute_webhook_signature(secret, ts, raw_body)
    return f"t={ts},v1={sig}"


async def send_payment_webhook(
    client: httpx.AsyncClient,
    order_id: str,
    amount: float,
    *,
    event_id: str | None = None,
    event_type: str = "payment.succeeded",
    secret: str = TEST_WEBHOOK_SECRET,
    timestamp: int | None = None,
    signature_override: str | None = None,
    raw_override: bytes | None = None,
) -> httpx.Response:
    payload = {
        "id": event_id or f"evt_{uuid.uuid4().hex[:12]}",
        "type": event_type,
        "data": {"order_id": order_id, "amount": amount},
    }
    raw = raw_override if raw_override is not None else json.dumps(payload).encode("utf-8")
    sig_header = signature_override if signature_override is not None else sign_webhook(raw, secret=secret, timestamp=timestamp)
    headers = {"Content-Type": "application/json"}
    if sig_header is not None:
        headers["X-Signature"] = sig_header
    return await client.post("/api/payments/webhook", content=raw, headers=headers)


def auth_headers(token: str, **extra) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {token}"}
    headers.update(extra)
    return headers


@pytest_asyncio.fixture
async def app_instance(tmp_path: Path):
    settings = make_settings(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest_asyncio.fixture
async def client(app_instance):
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
