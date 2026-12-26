from __future__ import annotations

import asyncio
import uuid

import httpx
import pytest

from app.main import create_app
from tests.conftest import auth_headers, make_settings, send_payment_webhook


async def test_health_and_openapi_docs(client: httpx.AsyncClient):
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "healthy"

    docs = await client.get("/docs")
    assert docs.status_code == 200
    schema = await client.get("/openapi.json")
    assert schema.status_code == 200
    paths = schema.json()["paths"]
    for required in [
        "/api/orders",
        "/api/orders/{order_id}",
        "/api/orders/{order_id}/status",
        "/api/orders/{order_id}/track",
        "/api/riders/{rider_id}/location",
        "/api/riders/{rider_id}/offers",
        "/api/riders/{rider_id}/offers/{offer_id}/accept",
        "/api/payments/webhook",
        "/api/support/ask",
        "/api/eval/actors",
    ]:
        assert required in paths, f"Missing OpenAPI path: {required}"


async def test_eval_actors_disabled_by_env_flag(tmp_path):
    app = create_app(make_settings(tmp_path, enable_eval_hooks=False))
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            r = await ac.post(
                "/api/eval/actors",
                json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
            )
            assert r.status_code == 404
            assert r.json()["error"]["code"] == "EVAL_HOOKS_DISABLED"


async def test_auth_rbac_and_consistent_error_format(client: httpx.AsyncClient):
    # Register customer, restaurant, rider, admin
    cust_res = await client.post(
        "/api/auth/register",
        json={"name": "Alice", "email": "alice@test.io", "password": "password123", "role": "customer"},
    )
    assert cust_res.status_code == 201
    cust_token = cust_res.json()["token"]

    rest_res = await client.post(
        "/api/auth/register",
        json={
            "name": "Biryani House",
            "email": "rest@test.io",
            "password": "password123",
            "role": "restaurant",
            "location": {"lat": 12.9716, "lng": 77.5946},
        },
    )
    assert rest_res.status_code == 201
    rest_id = rest_res.json()["actor"]["id"]
    rest_token = rest_res.json()["token"]

    # Login check
    login_res = await client.post("/api/auth/login", json={"email": "alice@test.io", "password": "password123"})
    assert login_res.status_code == 200
    assert login_res.json()["actor"]["role"] == "customer"

    # Bad login -> consistent error format
    bad_login = await client.post("/api/auth/login", json={"email": "alice@test.io", "password": "wrong"})
    assert bad_login.status_code == 401
    assert set(bad_login.json()["error"].keys()) >= {"code", "message", "details", "request_id"}

    # Missing auth -> 401
    unauth = await client.get("/api/orders")
    assert unauth.status_code == 401
    assert unauth.json()["error"]["code"] == "AUTHENTICATION_REQUIRED"

    # Restaurant cannot create order -> 403
    forbid = await client.post(
        "/api/orders",
        headers=auth_headers(rest_token, **{"Idempotency-Key": "k-forbid"}),
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Dosa", "quantity": 1, "price": 120}],
            "dropoff": {"lat": 12.98, "lng": 77.60},
        },
    )
    assert forbid.status_code == 403
    assert forbid.json()["error"]["code"] == "FORBIDDEN"

    # Validation error -> 422 consistent envelope
    invalid = await client.post(
        "/api/orders",
        headers=auth_headers(cust_token, **{"Idempotency-Key": "k-invalid"}),
        json={"restaurant_id": rest_id, "items": [], "dropoff": {"lat": 999, "lng": 77.6}},
    )
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "VALIDATION_ERROR"


async def test_idempotent_order_creation_and_conflict(client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    body = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Margherita", "quantity": 2, "price": 250.0}],
        "dropoff": {"lat": 12.98, "lng": 77.60},
    }

    # Missing Idempotency-Key rejected
    missing = await client.post("/api/orders", headers=auth_headers(cust["token"]), json=body)
    assert missing.status_code == 400
    assert missing.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    # Concurrent duplicate creation with same Idempotency-Key returns same order ID
    key = f"idem-{uuid.uuid4().hex[:8]}"
    r1, r2, r3 = await asyncio.gather(
        client.post("/api/orders", headers=auth_headers(cust["token"], **{"Idempotency-Key": key}), json=body),
        client.post("/api/orders", headers=auth_headers(cust["token"], **{"Idempotency-Key": key}), json=body),
        client.post("/api/orders", headers=auth_headers(cust["token"], **{"Idempotency-Key": key}), json=body),
    )
    assert {r1.status_code, r2.status_code, r3.status_code} <= {200, 201}
    ids = {r1.json()["id"], r2.json()["id"], r3.json()["id"]}
    assert len(ids) == 1
    assert r1.json()["total"] == 500.0
    assert r1.json()["status"] == "PLACED"

    # Same key with different payload -> 409 conflict
    modified = {**body, "items": [{"name": "Pepperoni", "quantity": 1, "price": 400.0}]}
    conflict = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": key}),
        json=modified,
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


async def test_full_state_machine_and_cancellation_rules(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    ord_res = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": "sm-1"}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Thali", "quantity": 1, "price": 199.5}],
            "dropoff": {"lat": 12.981, "lng": 77.604},
        },
    )
    assert ord_res.status_code == 201
    order_id = ord_res.json()["id"]
    total = ord_res.json()["total"]

    # Illegal skip PLACED -> READY
    bad = await client.post(
        f"/api/orders/{order_id}/status",
        headers=auth_headers(rest["token"]),
        json={"status": "READY"},
    )
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # Pay first, then ACCEPTED -> READY -> dispatch -> accept -> PICKED_UP -> DELIVERED
    wh = await send_payment_webhook(client, order_id, total)
    assert wh.status_code == 200

    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=auth_headers(rest["token"]),
            json={"status": "ACCEPTED"},
        )
    ).status_code == 200

    # Customer cannot mark READY
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=auth_headers(cust["token"]),
            json={"status": "READY"},
        )
    ).status_code == 403

    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=auth_headers(rest["token"]),
            json={"status": "READY"},
        )
    ).status_code == 200

    await app_instance.state.dispatch.drain_queue()
    offers = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth_headers(rider["token"]))).json()["offers"]
    assert len(offers) == 1
    assert offers[0]["order_id"] == order_id

    accept = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
        headers=auth_headers(rider["token"]),
    )
    assert accept.status_code == 200
    assert accept.json()["rider_active_orders"] == 1

    # Customer cannot cancel after READY
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=auth_headers(cust["token"]),
            json={"status": "CANCELLED"},
        )
    ).status_code == 403

    # Rider picks up and delivers
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=auth_headers(rider["token"]),
            json={"status": "PICKED_UP"},
        )
    ).status_code == 200

    delivered = await client.post(
        f"/api/orders/{order_id}/status",
        headers=auth_headers(rider["token"]),
        json={"status": "DELIVERED"},
    )
    assert delivered.status_code == 200
    assert delivered.json()["status"] == "DELIVERED"
    assert delivered.json()["eta_seconds"] == 0

    # Terminal state rejects further transitions
    after = await client.post(
        f"/api/orders/{order_id}/status",
        headers=auth_headers(rest["token"]),
        json={"status": "CANCELLED"},
    )
    assert after.status_code == 409
    assert after.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # Rider capacity is released back to 0
    with app_instance.state.db.read() as conn:
        active = conn.execute("SELECT active_orders_count FROM riders WHERE id = ?", (rider["id"],)).fetchone()[0]
    assert active == 0
