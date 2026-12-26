from __future__ import annotations

import asyncio
import time

import httpx

from tests.conftest import auth_headers, send_payment_webhook


async def _make_ready_order(client: httpx.AsyncClient, cust, rest, key: str, dropoff=(12.98, 77.60)) -> str:
    res = await client.post(
        "/api/orders",
        headers=auth_headers(cust["token"], **{"Idempotency-Key": key}),
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Bowl", "quantity": 1, "price": 220.0}],
            "pickup": {"lat": 12.9716, "lng": 77.5946},
            "dropoff": {"lat": dropoff[0], "lng": dropoff[1]},
        },
    )
    assert res.status_code == 201
    oid = res.json()["id"]
    await send_payment_webhook(client, oid, 220.0)
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers=auth_headers(rest["token"]), json={"status": "READY"})
    return oid


async def test_parallel_dispatch_and_accept_race_zero_double_assignment(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 5,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    riders = actors["riders"]

    oid = await _make_ready_order(client, cust, rest, "race-1")

    # Fire 5 parallel dispatch workers against the queue
    await asyncio.gather(
        *[app_instance.state.dispatch.process_one_job(worker_id=f"w-{i}") for i in range(5)]
    )

    # Strictly ONE pending offer should exist across all riders
    all_offers = []
    for r in riders:
        ro = (await client.get(f"/api/riders/{r['id']}/offers", headers=auth_headers(r["token"]))).json()["offers"]
        all_offers.extend([(r, o) for o in ro])
    assert len(all_offers) == 1

    winner_rider, offer = all_offers[0]

    # Fire 8 concurrent accept calls for the exact same offer -> strictly 1 succeeds!
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{winner_rider['id']}/offers/{offer['offer_id']}/accept",
                headers=auth_headers(winner_rider["token"]),
            )
            for _ in range(8)
        ]
    )
    ok_count = sum(1 for res in results if res.status_code == 200)
    conflict_count = sum(1 for res in results if res.status_code == 409)
    assert ok_count == 1
    assert conflict_count == 7

    with app_instance.state.db.read() as conn:
        order_row = conn.execute("SELECT assigned_rider_id FROM orders WHERE id = ?", (oid,)).fetchone()
        rider_row = conn.execute("SELECT active_orders_count FROM riders WHERE id = ?", (winner_rider["id"],)).fetchone()
        assert order_row["assigned_rider_id"] == winner_rider["id"]
        assert rider_row["active_orders_count"] == 1


async def test_offer_timeout_and_late_accept_moves_to_next_rider(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    r1, r2 = actors["riders"]

    # Place r1 closer than r2
    await client.post(f"/api/riders/{r1['id']}/location", headers=auth_headers(r1["token"]), json={"lat": 12.9717, "lng": 77.5947})
    await client.post(f"/api/riders/{r2['id']}/location", headers=auth_headers(r2["token"]), json={"lat": 12.9750, "lng": 77.5950})

    oid = await _make_ready_order(client, cust, rest, "timeout-1")
    await app_instance.state.dispatch.drain_queue()

    # Nearest rider r1 receives first offer
    r1_offers = (await client.get(f"/api/riders/{r1['id']}/offers", headers=auth_headers(r1["token"]))).json()["offers"]
    assert len(r1_offers) == 1
    first_offer_id = r1_offers[0]["offer_id"]

    # Simulate offer expiring (> 30s elapsed)
    with app_instance.state.db.transaction() as conn:
        conn.execute("UPDATE dispatch_offers SET expires_at = ? WHERE id = ?", (time.time() - 5, first_offer_id))

    # r1 tries to accept AFTER timeout -> 409 OFFER_EXPIRED & auto re-dispatch enqueued!
    late_accept = await client.post(
        f"/api/riders/{r1['id']}/offers/{first_offer_id}/accept",
        headers=auth_headers(r1["token"]),
    )
    assert late_accept.status_code == 409
    assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

    # Dispatch worker runs -> next nearest rider r2 receives offer
    await app_instance.state.dispatch.drain_queue()
    r2_offers = (await client.get(f"/api/riders/{r2['id']}/offers", headers=auth_headers(r2["token"]))).json()["offers"]
    assert len(r2_offers) == 1
    assert r2_offers[0]["order_id"] == oid

    # r2 accepts and gets the order
    ok = await client.post(
        f"/api/riders/{r2['id']}/offers/{r2_offers[0]['offer_id']}/accept",
        headers=auth_headers(r2["token"]),
    )
    assert ok.status_code == 200
    assert ok.json()["rider_id"] == r2["id"]


async def test_route_batching_respects_capacity(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]
    c1, c2 = actors["customers"]

    # First order offered and accepted
    o1 = await _make_ready_order(client, c1, rest, "batch-1", dropoff=(12.982, 77.605))
    await app_instance.state.dispatch.drain_queue()
    offers1 = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth_headers(rider["token"]))).json()["offers"]
    assert len(offers1) == 1
    acc1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers1[0]['offer_id']}/accept",
        headers=auth_headers(rider["token"]),
    )
    assert acc1.status_code == 200
    assert acc1.json()["rider_active_orders"] == 1

    # Second order along nearly identical route -> batched onto same rider with capacity 2!
    o2 = await _make_ready_order(client, c2, rest, "batch-2", dropoff=(12.984, 77.606))
    await app_instance.state.dispatch.drain_queue()
    offers2 = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth_headers(rider["token"]))).json()["offers"]
    assert len(offers2) == 1
    assert offers2[0]["is_batched"] is True

    acc2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers2[0]['offer_id']}/accept",
        headers=auth_headers(rider["token"]),
    )
    assert acc2.status_code == 200
    assert acc2.json()["is_batched"] is True
    assert acc2.json()["batch_group_id"] is not None
    assert acc2.json()["rider_active_orders"] == 2

    # 3rd order must NOT be offered because rider is now at capacity (2/2)
    await _make_ready_order(client, c1, rest, "batch-3", dropoff=(12.983, 77.605))
    await app_instance.state.dispatch.drain_queue()
    offers3 = (await client.get(f"/api/riders/{rider['id']}/offers", headers=auth_headers(rider["token"]))).json()["offers"]
    assert len(offers3) == 0


async def test_reject_offer_moves_to_next_rider(app_instance, client: httpx.AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    r1, r2 = actors["riders"]
    await client.post(f"/api/riders/{r1['id']}/location", headers=auth_headers(r1["token"]), json={"lat": 12.9716, "lng": 77.5946})
    await client.post(f"/api/riders/{r2['id']}/location", headers=auth_headers(r2["token"]), json={"lat": 12.9740, "lng": 77.5960})

    await _make_ready_order(client, cust, rest, "rej-1")
    await app_instance.state.dispatch.drain_queue()

    r1_off = (await client.get(f"/api/riders/{r1['id']}/offers", headers=auth_headers(r1["token"]))).json()["offers"][0]
    rej = await client.post(
        f"/api/riders/{r1['id']}/offers/{r1_off['offer_id']}/reject",
        headers=auth_headers(r1["token"]),
    )
    assert rej.status_code == 200

    await app_instance.state.dispatch.drain_queue()
    r2_off = (await client.get(f"/api/riders/{r2['id']}/offers", headers=auth_headers(r2["token"]))).json()["offers"]
    assert len(r2_off) == 1
