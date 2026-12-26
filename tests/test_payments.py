from __future__ import annotations

import json
import time

import httpx

from tests.conftest import TEST_WEBHOOK_SECRET, auth_headers, send_payment_webhook, sign_webhook


async def _create_order(client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    res = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": f"pay-{time.time_ns()}"}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Pasta", "quantity": 1, "price": 300.0}],
            "dropoff": {"lat": 12.98, "lng": 77.60},
        },
    )
    return res.json(), cust, rest


async def test_cannot_accept_before_payment(client: httpx.AsyncClient):
    order, _, rest = await _create_order(client)
    r = await client.post(
        f"/api/orders/{order['id']}/status",
        headers=auth_headers(rest["token"]),
        json={"status": "ACCEPTED"},
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "PAYMENT_REQUIRED"


async def test_forged_tampered_and_replayed_webhooks_rejected(client: httpx.AsyncClient):
    order, _, rest = await _create_order(client)

    # 1. Missing signature
    r_missing = await client.post(
        "/api/payments/webhook",
        json={"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 300.0}},
    )
    assert r_missing.status_code == 401
    assert r_missing.json()["error"]["code"] == "MISSING_WEBHOOK_SIGNATURE"

    # 2. Forged signature (wrong secret)
    r_forged = await send_payment_webhook(client, order["id"], 300.0, secret="whsec_wrong_secret")
    assert r_forged.status_code == 401
    assert r_forged.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 3. Tampered body (signed for amount 300, sent with amount 1)
    original_raw = json.dumps(
        {"id": "evt_tamper", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 300.0}}
    ).encode("utf-8")
    tampered_raw = json.dumps(
        {"id": "evt_tamper", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 1.0}}
    ).encode("utf-8")
    r_tamper = await send_payment_webhook(
        client,
        order["id"],
        1.0,
        signature_override=sign_webhook(original_raw, secret=TEST_WEBHOOK_SECRET),
        raw_override=tampered_raw,
    )
    assert r_tamper.status_code == 401
    assert r_tamper.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 4. Replayed webhook with stale timestamp (> 300s old)
    stale_ts = int(time.time()) - 600
    r_replay = await send_payment_webhook(client, order["id"], 300.0, timestamp=stale_ts)
    assert r_replay.status_code == 401
    assert r_replay.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"

    # 5. Amount mismatch with valid signature -> 422
    r_amt = await send_payment_webhook(client, order["id"], 99.0)
    assert r_amt.status_code == 422
    assert r_amt.json()["error"]["code"] == "AMOUNT_MISMATCH"

    # Order must still be unpaid and unaccepted
    still_blocked = await client.post(
        f"/api/orders/{order['id']}/status",
        headers=auth_headers(rest["token"]),
        json={"status": "ACCEPTED"},
    )
    assert still_blocked.status_code == 409


async def test_valid_webhook_and_idempotent_duplicate(client: httpx.AsyncClient):
    order, cust, rest = await _create_order(client)

    r1 = await send_payment_webhook(client, order["id"], 300.0, event_id="evt_unique_123")
    assert r1.status_code == 200
    assert r1.json()["duplicate"] is False
    assert r1.json()["payment_status"] == "SUCCEEDED"

    # Duplicate delivery with same event_id -> 200 duplicate=True, zero duplicate events logged
    r2 = await send_payment_webhook(client, order["id"], 300.0, event_id="evt_unique_123")
    assert r2.status_code == 200
    assert r2.json()["duplicate"] is True

    events = (await client.get(f"/api/orders/{order['id']}/events", headers=auth_headers(cust["token"]))).json()["events"]
    payment_events = [e for e in events if e["event_type"] == "payment"]
    assert len(payment_events) == 1

    # Restaurant can now accept order
    acc = await client.post(
        f"/api/orders/{order['id']}/status",
        headers=auth_headers(rest["token"]),
        json={"status": "ACCEPTED"},
    )
    assert acc.status_code == 200
    assert acc.json()["status"] == "ACCEPTED"
