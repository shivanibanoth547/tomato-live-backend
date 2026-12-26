from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from typing import Any

from app.config import Settings
from app.db import Database, append_order_event, row_to_dict
from app.errors import AppError
from app.geo import SpatialStore, estimate_eta_seconds
from app.realtime import RealtimeHub
from app.schemas import CreateOrderRequest
from app.security import Actor
from app.state_machine import normalize_status, validate_transition
from app.surge import SurgeEngine


class OrderService:
    def __init__(
        self,
        db: Database,
        spatial: SpatialStore,
        realtime: RealtimeHub,
        surge: SurgeEngine,
        settings: Settings,
        dispatch_event: asyncio.Event,
    ) -> None:
        self.db = db
        self.spatial = spatial
        self.realtime = realtime
        self.surge = surge
        self.settings = settings
        self.dispatch_event = dispatch_event

    def serialize_order(self, row: dict[str, Any], include_live_rider: bool = True) -> dict[str, Any]:
        items = json.loads(row["items_json"])
        rider_snapshot = None
        rider_lat = None
        rider_lng = None
        rider_speed = None

        rider_id = row.get("assigned_rider_id")
        if include_live_rider and rider_id:
            loc = self.spatial.get(rider_id)
            if loc is not None:
                is_online = (time.time() - loc.last_seen_at) <= self.settings.rider_offline_seconds
                rider_snapshot = {
                    "rider_id": rider_id,
                    "lat": loc.lat,
                    "lng": loc.lng,
                    "heading": loc.heading,
                    "speed_kmh": loc.speed_kmh,
                    "last_seen_at": loc.last_seen_at,
                    "is_online": is_online,
                }
                rider_lat = loc.lat
                rider_lng = loc.lng
                rider_speed = loc.speed_kmh
            else:
                with self.db.read() as conn:
                    rrow = conn.execute(
                        "SELECT last_lat, last_lng, heading, speed_kmh, last_seen_at, is_online FROM riders WHERE id = ?",
                        (rider_id,),
                    ).fetchone()
                if rrow and rrow["last_lat"] is not None and rrow["last_lng"] is not None:
                    seen = rrow["last_seen_at"] or 0.0
                    is_online = bool(rrow["is_online"]) and (time.time() - seen) <= self.settings.rider_offline_seconds
                    rider_snapshot = {
                        "rider_id": rider_id,
                        "lat": rrow["last_lat"],
                        "lng": rrow["last_lng"],
                        "heading": rrow["heading"],
                        "speed_kmh": rrow["speed_kmh"],
                        "last_seen_at": seen,
                        "is_online": is_online,
                    }
                    rider_lat = rrow["last_lat"]
                    rider_lng = rrow["last_lng"]
                    rider_speed = rrow["speed_kmh"]

        eta_s = estimate_eta_seconds(
            status=row["status"],
            pickup_lat=row["pickup_lat"],
            pickup_lng=row["pickup_lng"],
            dropoff_lat=row["dropoff_lat"],
            dropoff_lng=row["dropoff_lng"],
            rider_lat=rider_lat,
            rider_lng=rider_lng,
            rider_speed_kmh=rider_speed,
            prep_seconds=row["prep_seconds"],
            accepted_at=row.get("accepted_at"),
            surge_multiplier=row.get("surge_multiplier", 1.0),
            default_city_speed_kmh=self.settings.default_city_speed_kmh,
            road_distance_factor=self.settings.road_distance_factor,
            pickup_dwell_seconds=self.settings.pickup_dwell_seconds,
        )

        return {
            "id": row["id"],
            "status": row["status"],
            "total": round(float(row["total"]), 2),
            "currency": row["currency"],
            "payment_status": row["payment_status"],
            "customer_id": row["customer_id"],
            "restaurant_id": row["restaurant_id"],
            "assigned_rider_id": rider_id,
            "is_batched": bool(row.get("is_batched", 0)),
            "batch_group_id": row.get("batch_group_id"),
            "surge_multiplier": round(float(row.get("surge_multiplier", 1.0)), 2),
            "items": items,
            "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
            "dropoff": {"lat": row["dropoff_lat"], "lng": row["dropoff_lng"]},
            "eta_seconds": eta_s,
            "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
            "rider_location": rider_snapshot,
            "status_version": int(row["status_version"]),
            "cancellation_reason": row.get("cancellation_reason"),
            "notes": row.get("notes"),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "paid_at": row.get("paid_at"),
            "accepted_at": row.get("accepted_at"),
            "ready_at": row.get("ready_at"),
            "assigned_at": row.get("assigned_at"),
            "picked_up_at": row.get("picked_up_at"),
            "delivered_at": row.get("delivered_at"),
            "cancelled_at": row.get("cancelled_at"),
        }

    def get_order_row(self, order_id: str) -> dict[str, Any]:
        with self.db.read() as conn:
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
        if row is None:
            raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
        return row_to_dict(row)  # type: ignore[return-value]

    def authorize_order_view(self, order: dict[str, Any], actor: Actor) -> None:
        if actor.role == "admin":
            return
        if actor.role == "customer" and order["customer_id"] == actor.id:
            return
        if actor.role == "restaurant" and order["restaurant_id"] == actor.id:
            return
        if actor.role == "rider" and order.get("assigned_rider_id") == actor.id:
            return
        raise AppError(403, "FORBIDDEN", "You do not have permission to view this order")

    def get_order(self, order_id: str, actor: Actor) -> dict[str, Any]:
        row = self.get_order_row(order_id)
        self.authorize_order_view(row, actor)
        return self.serialize_order(row)

    def get_order_events(self, order_id: str, since_seq: int = 0) -> list[dict[str, Any]]:
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT seq, order_id, event_type, payload_json, created_at FROM order_events WHERE order_id = ? AND seq > ? ORDER BY seq ASC",
                (order_id, since_seq),
            ).fetchall()
        return [
            {
                "seq": int(r["seq"]),
                "order_id": r["order_id"],
                "event_type": r["event_type"],
                "payload": json.loads(r["payload_json"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def list_orders(self, actor: Actor, limit: int = 50, status: str | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []

        if actor.role == "customer":
            clauses.append("customer_id = ?")
            params.append(actor.id)
        elif actor.role == "restaurant":
            clauses.append("restaurant_id = ?")
            params.append(actor.id)
        elif actor.role == "rider":
            clauses.append("assigned_rider_id = ?")
            params.append(actor.id)

        if status:
            clauses.append("status = ?")
            params.append(normalize_status(status))

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 200)))
        with self.db.read() as conn:
            rows = conn.execute(
                f"SELECT * FROM orders {where} ORDER BY created_at DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [self.serialize_order(row_to_dict(r)) for r in rows]  # type: ignore[arg-type]

    @staticmethod
    def _compute_request_hash(payload: CreateOrderRequest) -> str:
        canonical = json.dumps(payload.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    async def create_order(
        self,
        actor: Actor,
        payload: CreateOrderRequest,
        idempotency_key: str | None,
    ) -> tuple[dict[str, Any], bool]:
        if not idempotency_key or not idempotency_key.strip():
            raise AppError(
                400,
                "MISSING_IDEMPOTENCY_KEY",
                "The Idempotency-Key header is required when creating an order",
            )
        idem_key = idempotency_key.strip()
        if len(idem_key) > 200:
            raise AppError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be at most 200 characters")

        req_hash = self._compute_request_hash(payload)

        # Fast-path idempotency lookup
        with self.db.read() as conn:
            existing = conn.execute(
                "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
                (actor.id, idem_key),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != req_hash:
                    raise AppError(
                        409,
                        "IDEMPOTENCY_KEY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload",
                    )
                return self.serialize_order(row_to_dict(existing)), True  # type: ignore[arg-type]

            rest = conn.execute(
                "SELECT id, role, lat, lng FROM actors WHERE id = ?",
                (payload.restaurant_id,),
            ).fetchone()

        if rest is None or rest["role"] != "restaurant":
            raise AppError(404, "RESTAURANT_NOT_FOUND", f"Restaurant '{payload.restaurant_id}' not found")

        pickup_lat = payload.pickup.lat if payload.pickup else rest["lat"]
        pickup_lng = payload.pickup.lng if payload.pickup else rest["lng"]
        if pickup_lat is None or pickup_lng is None:
            raise AppError(
                422,
                "MISSING_PICKUP_LOCATION",
                "Pickup coordinates are required when the restaurant has no default location",
            )

        items_list = [item.model_dump() for item in payload.items]
        subtotal = round(sum(i["price"] * i["quantity"] for i in items_list), 2)
        surge_mult = self.surge.get_multiplier(pickup_lat, pickup_lng)
        total = round(subtotal, 2)

        now = time.time()
        order_id = f"ord_{uuid.uuid4().hex[:16]}"
        eta_s = estimate_eta_seconds(
            status="PLACED",
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            dropoff_lat=payload.dropoff.lat,
            dropoff_lng=payload.dropoff.lng,
            prep_seconds=payload.prep_seconds,
            surge_multiplier=surge_mult,
            default_city_speed_kmh=self.settings.default_city_speed_kmh,
            road_distance_factor=self.settings.road_distance_factor,
            pickup_dwell_seconds=self.settings.pickup_dwell_seconds,
            now=now,
        )

        event: dict[str, Any] | None = None
        try:
            with self.db.transaction() as conn:
                conn.execute(
                    """
                    INSERT INTO orders (
                        id, customer_id, restaurant_id, status, status_version, payment_status,
                        total, currency, items_json, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
                        surge_multiplier, eta_seconds, prep_seconds, idempotency_key, request_hash,
                        notes, created_at, updated_at
                    ) VALUES (?, ?, ?, 'PLACED', 1, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        actor.id,
                        payload.restaurant_id,
                        total,
                        payload.currency.upper(),
                        json.dumps(items_list),
                        pickup_lat,
                        pickup_lng,
                        payload.dropoff.lat,
                        payload.dropoff.lng,
                        surge_mult,
                        eta_s,
                        payload.prep_seconds,
                        idem_key,
                        req_hash,
                        payload.notes,
                        now,
                        now,
                    ),
                )
                event = append_order_event(
                    conn,
                    order_id,
                    "status",
                    {
                        "order_id": order_id,
                        "status": "PLACED",
                        "payment_status": "PENDING",
                        "total": total,
                        "surge_multiplier": surge_mult,
                        "eta_seconds": eta_s,
                    },
                    created_at=now,
                )
                row = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        except sqlite3.IntegrityError:
            # Concurrent duplicate with same (customer_id, idempotency_key)
            with self.db.read() as conn:
                existing = conn.execute(
                    "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
                    (actor.id, idem_key),
                ).fetchone()
            if existing is None:
                raise
            if existing["request_hash"] != req_hash:
                raise AppError(
                    409,
                    "IDEMPOTENCY_KEY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload",
                )
            return self.serialize_order(row_to_dict(existing)), True  # type: ignore[arg-type]

        serialized = self.serialize_order(row)  # type: ignore[arg-type]
        if event is not None:
            await self.realtime.publish(order_id, "status", event["payload"], seq=event["seq"])
        return serialized, False

    async def transition_status(
        self,
        order_id: str,
        target_status_raw: str,
        actor: Actor,
        reason: str | None = None,
    ) -> dict[str, Any]:
        target = normalize_status(target_status_raw)
        now = time.time()
        enqueue_dispatch = False
        event: dict[str, Any] | None = None

        with self.db.transaction() as conn:
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if row is None:
                raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

            current = row["status"]
            # Check ownership BEFORE exposing transition details
            if actor.role == "customer" and row["customer_id"] != actor.id:
                raise AppError(403, "FORBIDDEN", "You can only modify your own orders")
            if actor.role == "restaurant" and row["restaurant_id"] != actor.id:
                raise AppError(403, "FORBIDDEN", "You can only modify your restaurant's orders")
            if actor.role == "rider" and row["assigned_rider_id"] != actor.id:
                raise AppError(403, "FORBIDDEN", "Only the assigned rider can update this order status")

            validate_transition(current, target, actor.role)

            # M6: Only accept an order after payment succeeds
            if target == "ACCEPTED" and row["payment_status"] != "SUCCEEDED":
                raise AppError(
                    409,
                    "PAYMENT_REQUIRED",
                    "Order cannot be accepted until payment succeeds",
                    {"order_id": order_id, "payment_status": row["payment_status"]},
                )

            if target == "PICKED_UP" and not row["assigned_rider_id"]:
                raise AppError(
                    409,
                    "RIDER_NOT_ASSIGNED",
                    "Order cannot be marked PICKED_UP before a rider is assigned",
                )

            updates: list[str] = ["status = ?", "status_version = status_version + 1", "updated_at = ?"]
            params: list[Any] = [target, now]

            if target == "ACCEPTED":
                updates.append("accepted_at = ?")
                params.append(now)
            elif target == "READY":
                updates.append("ready_at = ?")
                params.append(now)
                enqueue_dispatch = True
            elif target == "PICKED_UP":
                updates.append("picked_up_at = ?")
                params.append(now)
            elif target == "DELIVERED":
                updates.append("delivered_at = ?")
                params.append(now)
                updates.append("eta_seconds = 0")
                if row["assigned_rider_id"]:
                    conn.execute(
                        "UPDATE riders SET active_orders_count = MAX(0, active_orders_count - 1), updated_at = ? WHERE id = ?",
                        (now, row["assigned_rider_id"]),
                    )
            elif target == "CANCELLED":
                updates.append("cancelled_at = ?")
                params.append(now)
                updates.append("eta_seconds = NULL")
                if reason:
                    updates.append("cancellation_reason = ?")
                    params.append(reason)
                # Cancel any pending offers & queued dispatch jobs
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE order_id = ? AND status = 'PENDING'",
                    (now, order_id),
                )
                conn.execute(
                    "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE order_id = ? AND status IN ('PENDING', 'PROCESSING')",
                    (now, order_id),
                )
                # Release rider capacity if one was assigned
                if row["assigned_rider_id"]:
                    conn.execute(
                        "UPDATE riders SET active_orders_count = MAX(0, active_orders_count - 1), updated_at = ? WHERE id = ?",
                        (now, row["assigned_rider_id"]),
                    )

            params.append(order_id)
            params.append(row["status_version"])
            cur = conn.execute(
                f"UPDATE orders SET {', '.join(updates)} WHERE id = ? AND status_version = ?",
                tuple(params),
            )
            if cur.rowcount != 1:
                raise AppError(409, "CONCURRENT_MODIFICATION", "Order was modified concurrently; retry")

            # Transactional outbox: enqueue async dispatch job when READY (never dispatch inside HTTP request!)
            if enqueue_dispatch and not row["assigned_rider_id"]:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO dispatch_jobs (order_id, status, attempt, run_after, created_at, updated_at)
                    VALUES (?, 'PENDING', 0, ?, ?, ?)
                    """,
                    (order_id, now, now, now),
                )

            updated_row = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
            serialized = self.serialize_order(updated_row)  # type: ignore[arg-type]

            event = append_order_event(
                conn,
                order_id,
                "status",
                {
                    "order_id": order_id,
                    "previous_status": current,
                    "status": target,
                    "assigned_rider_id": serialized["assigned_rider_id"],
                    "eta_seconds": serialized["eta_seconds"],
                    "eta_minutes": serialized["eta_minutes"],
                    "reason": reason,
                },
                created_at=now,
            )

        if enqueue_dispatch:
            self.dispatch_event.set()

        if event is not None:
            await self.realtime.publish(order_id, "status", event["payload"], seq=event["seq"])

        return serialized
