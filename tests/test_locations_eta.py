from __future__ import annotations

import asyncio
import json
import time

import httpx

from tests.conftest import auth_headers, send_payment_webhook


async def test_rider_offline_after_60s_and_requeues_offer(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    r1, r2 = actors["riders"]

    now = time.time()
    # r1 is closest but silent for 75s; r2 just pinged
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers=auth_headers(r1["token"]),
        json={"lat": 12.9716, "lng": 77.5946, "timestamp": now},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers=auth_headers(r2["token"]),
        json={"lat": 12.9760, "lng": 77.5980, "timestamp": now},
    )

    ord_res = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": "off-1"}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Soup", "quantity": 1, "price": 150.0}],
            "dropoff": {"lat": 12.98, "lng": 77.60},
        },
    )
    oid = ord_res.json()["id"]
    await send_payment_webhook(client, oid, 150.0)
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "READY"})

    # r1 gets offer first
    await app_instance.state.dispatch.drain_queue()
    assert len((await client.get(f"/api/riders/{r1['id']}/offers", headers=auth_headers(r1["token"]))).json()["offers"]) == 1

    # Make r1 silent for 75s (simulate clock advance via last_seen_at)
    app_instance.state.spatial.upsert(r1["id"], 12.9716, 77.5946, timestamp=now - 75)
    app_instance.state.riders.flush_dirty_locations()

    offline = await app_instance.state.riders.sweep_offline_riders(now=now)
    assert r1["id"] in offline

    # Offer was expired and order moved to online rider r2
    await app_instance.state.dispatch.drain_queue()
    r2_offers = (await client.get(f"/api/riders/{r2['id']}/offers", headers=auth_headers(r2["token"]))).json()["offers"]
    assert len(r2_offers) == 1
    assert r2_offers[0]["order_id"] == oid


async def test_live_eta_updates_and_sse_tracking_stream(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    ord_res = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": "track-1"}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Noodles", "quantity": 1, "price": 180.0}],
            "pickup": {"lat": 12.9716, "lng": 77.5946},
            "dropoff": {"lat": 13.0016, "lng": 77.6246},
        },
    )
    oid = ord_res.json()["id"]
    await send_payment_webhook(client, oid, 180.0)
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "READY"})
    await app_instance.state.dispatch.drain_queue()

    offer = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth_headers(rider["token"]))).json()["offers"][0]
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers=auth_headers(rider["token"]),
    )
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rider["token"]), json={"status": "PICKED_UP"})

    # Subscribe directly to RealtimeHub to assert real-time event emission & decreasing ETA
    q = app_instance.state.realtime.subscribe_sse(oid)
    try:
        # Far ping
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers=auth_headers(rider["token"]),
            json={"lat": 12.9720, "lng": 77.5950, "speed_kmh": 25.0},
        )
        msg1 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert msg1["event"] == "location"
        eta_far = msg1["data"]["eta_seconds"]

        # Closer ping
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers=auth_headers(rider["token"]),
            json={"lat": 12.9980, "lng": 77.6210, "speed_kmh": 25.0},
        )
        msg2 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert msg2["event"] == "location"
        eta_close = msg2["data"]["eta_seconds"]

        assert eta_far > eta_close > 0
    finally:
        app_instance.state.realtime.unsubscribe_sse(oid, q)

    # Also verify HTTP SSE endpoint returns valid text/event-stream snapshot immediately
    captured_start: dict = {}
    captured_chunks: list[bytes] = []
    disconnected = asyncio.Event()

    async def receive():
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            captured_start.update(message)
        elif message["type"] == "http.response.body":
            body = message.get("body", b"")
            if body:
                captured_chunks.append(body)
                disconnected.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": f"/api/orders/{oid}/track",
        "raw_path": f"/api/orders/{oid}/track".encode("ascii"),
        "query_string": f"token={cust['token']}".encode("ascii"),
        "headers": [],
        "client": ("127.0.0.1", 50000),
        "server": ("test", 80),
    }
    sse_task = asyncio.create_task(app_instance(scope, receive, send))
    await asyncio.wait_for(disconnected.wait(), timeout=2.0)
    sse_task.cancel()
    try:
        await sse_task
    except asyncio.CancelledError:
        pass

    assert captured_start["status"] == 200
    headers = {k.lower(): v for k, v in captured_start["headers"]}
    assert b"text/event-stream" in headers[b"content-type"]
    first_chunk = b"".join(captured_chunks).decode("utf-8")
    assert "event: snapshot" in first_chunk
    assert oid in first_chunk
