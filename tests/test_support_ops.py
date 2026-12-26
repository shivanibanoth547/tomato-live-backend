from __future__ import annotations

import time

import httpx

from app.main import create_app
from tests.conftest import auth_headers, make_settings, send_payment_webhook


async def test_ai_support_grounded_answers_and_delay_classification(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]

    # Register admin for ops endpoints
    admin_res = await client.post(
        "/api/auth/register",
        json={"name": "Ops Admin", "email": "ops@tomato.io", "password": "password123", "role": "admin"},
    )
    admin_token = admin_res.json()["token"]

    ord_res = await client.post(
        "/api/orders",
        headers=auth_headers(c1["token"], **{"Idempotency-Key": "sup-1"}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Pizza", "quantity": 1, "price": 450.0}],
            "dropoff": {"lat": 12.98, "lng": 77.60},
        },
    )
    oid = ord_res.json()["id"]

    # Before payment -> PAYMENT_PENDING
    ask1 = await client.post(
        "/api/support/ask",
        headers=auth_headers(c1["token"]),
        json={"order_id": oid, "question": "Where is my order?"},
    )
    assert ask1.status_code == 200
    body1 = ask1.json()
    assert body1["grounded"] is True
    assert body1["status"] == "PLACED"
    assert body1["delay_classification"]["code"] == "PAYMENT_PENDING"
    assert len(body1["tool_calls"]) == 4

    # Other customer cannot snoop c1's order
    snoop = await client.post(
        "/api/support/ask",
        headers=auth_headers(c2["token"]),
        json={"order_id": oid, "question": "Where is my order?"},
    )
    assert snoop.status_code == 403

    # Simulate payment + accepted long ago -> KITCHEN_DELAY
    await send_payment_webhook(client, oid, 450.0)
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "ACCEPTED"})
    with app_instance.state.db.transaction() as conn:
        conn.execute("UPDATE orders SET accepted_at = ? WHERE id = ?", (time.time() - 1500, oid))

    ask2 = await client.post(
        "/api/support/ask",
        headers=auth_headers(c1["token"]),
        json={"order_id": oid, "question": "Why is it late?"},
    )
    assert ask2.status_code == 200
    assert ask2.json()["delay_classification"]["is_late"] is True
    assert ask2.json()["delay_classification"]["code"] == "KITCHEN_DELAY"

    # Ops delay aggregation sees this order
    ops_delays = await client.get("/api/ops/delays", headers=auth_headers(admin_token))
    assert ops_delays.status_code == 200
    assert ops_delays.json()["delayed_count"] == 1
    assert ops_delays.json()["by_reason"]["KITCHEN_DELAY"] == 1

    # Bonus: Surge override
    surge_set = await client.post(
        "/api/admin/surge",
        headers=auth_headers(admin_token),
        json={"zone_key": "*", "multiplier": 1.8, "reason": "Heavy rain"},
    )
    assert surge_set.status_code == 200
    assert app_instance.state.surge.get_multiplier(12.9716, 77.5946) == 1.8

    # Ops stats exposes invariant counters
    stats = await client.get("/api/ops/stats", headers=auth_headers(admin_token))
    assert stats.status_code == 200
    assert stats.json()["invariants"]["double_assigned_orders"] == 0
    assert stats.json()["invariants"]["riders_over_capacity"] == 0


async def test_rate_limiter_enforces_429(tmp_path):
    app = create_app(make_settings(tmp_path, rate_limit_enabled=True, rate_limit_default_per_minute=3))
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            statuses = [(await ac.get("/")).status_code for _ in range(4)]
            assert statuses[:3] == [200, 200, 200]
            assert statuses[3] == 429
            blocked = await ac.get("/")
            assert blocked.json()["error"]["code"] == "RATE_LIMITED"
            assert "Retry-After" in blocked.headers
