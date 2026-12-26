from __future__ import annotations

import asyncio
import sqlite3
import time
import uuid
from typing import Any

from app.config import Settings
from app.db import Database, append_order_event, row_to_dict
from app.errors import AppError
from app.geo import (
    SpatialStore,
    estimate_eta_seconds,
    haversine_km,
    route_direction_cosine,
)
from app.realtime import RealtimeHub
from app.security import Actor
from app.surge import SurgeEngine


class DispatchService:
    """Async queue-driven dispatch engine with strict single-assignment & capacity invariants.

    Bonus features included:
    - Route batching: allows a 2nd order on a rider (capacity >= 2) if pickup & dropoff align.
    - Surge-aware assignment: incorporates live demand/supply multiplier into dispatch score.
    """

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
        self.offers_created: int = 0
        self.offers_accepted: int = 0
        self.offers_expired: int = 0
        self.offers_rejected: int = 0
        self.batched_assignments: int = 0

    def list_rider_offers(
        self,
        rider_id: str,
        actor: Actor,
        include_all: bool = False,
    ) -> list[dict[str, Any]]:
        if actor.role != "admin" and not (actor.role == "rider" and actor.id == rider_id):
            raise AppError(403, "FORBIDDEN", "You can only view your own offers")

        now = time.time()
        with self.db.read() as conn:
            if include_all:
                rows = conn.execute(
                    """
                    SELECT o.*, ord.pickup_lat, ord.pickup_lng, ord.dropoff_lat, ord.dropoff_lng
                    FROM dispatch_offers o
                    JOIN orders ord ON ord.id = o.order_id
                    WHERE o.rider_id = ?
                    ORDER BY o.created_at DESC
                    LIMIT 100
                    """,
                    (rider_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT o.*, ord.pickup_lat, ord.pickup_lng, ord.dropoff_lat, ord.dropoff_lng
                    FROM dispatch_offers o
                    JOIN orders ord ON ord.id = o.order_id
                    WHERE o.rider_id = ? AND o.status = 'PENDING' AND o.expires_at > ?
                    ORDER BY o.created_at ASC
                    """,
                    (rider_id, now),
                ).fetchall()

        return [
            {
                "offer_id": r["id"],
                "order_id": r["order_id"],
                "status": r["status"],
                "distance_km": round(float(r["distance_km"]), 3),
                "score": round(float(r["score"]), 3),
                "surge_multiplier": round(float(r["surge_multiplier"]), 2),
                "is_batched": bool(r["is_batched"]),
                "round_number": int(r["round_number"]),
                "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
                "dropoff": {"lat": r["dropoff_lat"], "lng": r["dropoff_lng"]},
                "created_at": r["created_at"],
                "expires_at": r["expires_at"],
                "responded_at": r["responded_at"],
            }
            for r in rows
        ]

    def _is_batch_compatible(self, existing_order: dict[str, Any], new_order: dict[str, Any]) -> bool:
        if not self.settings.batching_enabled:
            return False
        pickup_dist = haversine_km(
            existing_order["pickup_lat"],
            existing_order["pickup_lng"],
            new_order["pickup_lat"],
            new_order["pickup_lng"],
        )
        if pickup_dist > self.settings.batch_max_pickup_detour_km:
            return False
        dropoff_dist = haversine_km(
            existing_order["dropoff_lat"],
            existing_order["dropoff_lng"],
            new_order["dropoff_lat"],
            new_order["dropoff_lng"],
        )
        cos_sim = route_direction_cosine(
            existing_order["pickup_lat"],
            existing_order["pickup_lng"],
            existing_order["dropoff_lat"],
            existing_order["dropoff_lng"],
            new_order["pickup_lat"],
            new_order["pickup_lng"],
            new_order["dropoff_lat"],
            new_order["dropoff_lng"],
        )
        return dropoff_dist <= self.settings.batch_max_dropoff_detour_km or cos_sim >= 0.45

    def _claim_next_job(self, worker_id: str, now: float) -> dict[str, Any] | None:
        with self.db.transaction() as conn:
            job = conn.execute(
                """
                SELECT * FROM dispatch_jobs
                WHERE status = 'PENDING' AND run_after <= ?
                ORDER BY run_after ASC, id ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if job is None:
                return None
            cur = conn.execute(
                """
                UPDATE dispatch_jobs
                SET status = 'PROCESSING', locked_by = ?, locked_at = ?, updated_at = ?
                WHERE id = ? AND status = 'PENDING'
                """,
                (worker_id, now, now, job["id"]),
            )
            if cur.rowcount != 1:
                return None
            return row_to_dict(job)

    async def process_one_job(self, worker_id: str = "worker-1", now: float | None = None) -> bool:
        """Pop and process a single dispatch job from the outbox queue."""
        ts = time.time() if now is None else now
        job = self._claim_next_job(worker_id, ts)
        if job is None:
            return False

        order_id = job["order_id"]
        attempt = int(job["attempt"]) + 1
        realtime_event: dict[str, Any] | None = None

        try:
            with self.db.read() as conn:
                order_row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                if order_row is None or order_row["status"] != "READY" or order_row["assigned_rider_id"] is not None:
                    with self.db.transaction() as tx:
                        tx.execute(
                            "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                            (ts, job["id"]),
                        )
                    return True
                order = dict(order_row)

                # If there is already a live PENDING offer for this order, mark job done
                live_offer = conn.execute(
                    "SELECT id FROM dispatch_offers WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?",
                    (order_id, ts),
                ).fetchone()
                if live_offer is not None:
                    with self.db.transaction() as tx:
                        tx.execute(
                            "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                            (ts, job["id"]),
                        )
                    return True

                # Riders already tried on this order (rejected/expired)
                tried_rows = conn.execute(
                    "SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = ? AND status IN ('REJECTED', 'EXPIRED')",
                    (order_id,),
                ).fetchall()
                tried_riders = {r["rider_id"] for r in tried_rows}

                # Load candidate rider capacities, active load, and any active orders for batching check
                rider_rows = conn.execute(
                    """
                    SELECT id, capacity, active_orders_count, is_online, is_available, last_seen_at
                    FROM riders
                    WHERE is_online = 1 AND is_available = 1 AND active_orders_count < capacity
                    """
                ).fetchall()
                rider_map = {r["id"]: dict(r) for r in rider_rows}

                # Count pending offers currently held by each rider so we don't spam one rider with 50 offers at once
                reserved_rows = conn.execute(
                    """
                    SELECT rider_id, COUNT(*) AS cnt FROM dispatch_offers
                    WHERE status = 'PENDING' AND expires_at > ?
                    GROUP BY rider_id
                    """,
                    (ts,),
                ).fetchall()
                reserved_map = {r["rider_id"]: int(r["cnt"]) for r in reserved_rows}

                # Active orders for riders who already carry >= 1 order (for route batching)
                busy_rider_ids = [rid for rid, r in rider_map.items() if r["active_orders_count"] > 0]
                active_by_rider: dict[str, list[dict[str, Any]]] = {}
                if busy_rider_ids:
                    ph = ",".join("?" for _ in busy_rider_ids)
                    arows = conn.execute(
                        f"""
                        SELECT assigned_rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
                        FROM orders
                        WHERE assigned_rider_id IN ({ph}) AND status IN ('READY', 'PICKED_UP')
                        """,
                        tuple(busy_rider_ids),
                    ).fetchall()
                    for ar in arows:
                        active_by_rider.setdefault(ar["assigned_rider_id"], []).append(dict(ar))

            # Expanding search radius across attempts
            radius = min(
                self.settings.dispatch_max_radius_km,
                self.settings.dispatch_radius_km + max(0, (attempt - 1) // 2) * 2.5,
            )
            nearby = self.spatial.nearby(
                order["pickup_lat"],
                order["pickup_lng"],
                radius_km=radius,
                max_age_seconds=self.settings.rider_offline_seconds,
                now=ts,
            )

            surge_mult = self.surge.get_multiplier(order["pickup_lat"], order["pickup_lng"], now=ts)

            # Build scored candidate list
            candidates: list[tuple[float, str, float, bool]] = []
            fallback_candidates: list[tuple[float, str, float, bool]] = []

            for loc, dist_km in nearby:
                rmeta = rider_map.get(loc.rider_id)
                if rmeta is None:
                    continue
                if loc.last_seen_at < ts - self.settings.rider_offline_seconds:
                    continue

                active_load = int(rmeta["active_orders_count"])
                reserved = reserved_map.get(loc.rider_id, 0)
                capacity = int(rmeta["capacity"])
                if active_load + reserved >= capacity:
                    continue

                is_batched = False
                if active_load > 0:
                    existing_orders = active_by_rider.get(loc.rider_id, [])
                    if not any(self._is_batch_compatible(eo, order) for eo in existing_orders):
                        continue
                    is_batched = True

                # Surge-aware score (lower is better):
                # - Distance is primary
                # - Idle riders slightly preferred over busy riders unless batch is very close
                # - During high surge, reduce batching penalty to clear backlog faster!
                batch_penalty = (0.35 / max(1.0, surge_mult)) if is_batched else 0.0
                score = dist_km + batch_penalty + (0.05 * reserved)

                entry = (score, loc.rider_id, dist_km, is_batched)
                if loc.rider_id not in tried_riders:
                    candidates.append(entry)
                else:
                    fallback_candidates.append(entry)

            # Pick best untried rider; only fall back to previously timed-out riders if none left after attempt >= 3
            pool = candidates if candidates else (fallback_candidates if attempt >= 3 else [])
            if not pool:
                # Re-schedule retry with mild backoff
                retry_delay = min(10.0, self.settings.dispatch_retry_delay_seconds)
                with self.db.transaction() as conn:
                    conn.execute(
                        """
                        UPDATE dispatch_jobs
                        SET status = 'PENDING', attempt = ?, run_after = ?, locked_by = NULL, locked_at = NULL, updated_at = ?
                        WHERE id = ?
                        """,
                        (attempt, ts + retry_delay, ts, job["id"]),
                    )
                return True

            pool.sort(key=lambda item: item[0])
            best_score, chosen_rider_id, chosen_dist, is_batched = pool[0]
            offer_id = f"off_{uuid.uuid4().hex[:16]}"
            expires_at = ts + self.settings.offer_ttl_seconds

            try:
                with self.db.transaction() as conn:
                    # Re-check order is still READY and unassigned under transaction lock
                    ord_check = conn.execute(
                        "SELECT status, assigned_rider_id FROM orders WHERE id = ?",
                        (order_id,),
                    ).fetchone()
                    if ord_check is None or ord_check["status"] != "READY" or ord_check["assigned_rider_id"] is not None:
                        conn.execute(
                            "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                            (ts, job["id"]),
                        )
                        return True

                    conn.execute(
                        """
                        INSERT INTO dispatch_offers (
                            id, order_id, rider_id, status, distance_km, score,
                            surge_multiplier, is_batched, round_number, created_at, expires_at
                        ) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            offer_id,
                            order_id,
                            chosen_rider_id,
                            chosen_dist,
                            best_score,
                            surge_mult,
                            1 if is_batched else 0,
                            attempt,
                            ts,
                            expires_at,
                        ),
                    )
                    conn.execute(
                        "UPDATE orders SET surge_multiplier = ?, updated_at = ? WHERE id = ?",
                        (surge_mult, ts, order_id),
                    )
                    conn.execute(
                        "UPDATE dispatch_jobs SET status = 'DONE', attempt = ?, updated_at = ? WHERE id = ?",
                        (attempt, ts, job["id"]),
                    )
                    realtime_event = append_order_event(
                        conn,
                        order_id,
                        "dispatch",
                        {
                            "order_id": order_id,
                            "action": "OFFER_SENT",
                            "offer_id": offer_id,
                            "rider_id": chosen_rider_id,
                            "distance_km": round(chosen_dist, 3),
                            "surge_multiplier": surge_mult,
                            "is_batched": is_batched,
                            "round_number": attempt,
                            "expires_at": expires_at,
                        },
                        created_at=ts,
                    )
                    self.offers_created += 1
            except sqlite3.IntegrityError:
                # Partial unique index caught another parallel worker creating a PENDING offer for this order!
                with self.db.transaction() as conn:
                    conn.execute(
                        "UPDATE dispatch_jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                        (ts, job["id"]),
                    )
                return True

            if realtime_event is not None:
                await self.realtime.publish(order_id, "dispatch", realtime_event["payload"], seq=realtime_event["seq"])
            return True

        except Exception as exc:
            with self.db.transaction() as conn:
                conn.execute(
                    """
                    UPDATE dispatch_jobs
                    SET status = 'PENDING', attempt = ?, run_after = ?, last_error = ?, locked_by = NULL, updated_at = ?
                    WHERE id = ?
                    """,
                    (attempt, ts + 2.0, str(exc)[:300], ts, job["id"]),
                )
            return True

    async def drain_queue(self, max_jobs: int = 50, worker_id: str = "worker-drain") -> int:
        processed = 0
        for _ in range(max_jobs):
            did = await self.process_one_job(worker_id=worker_id)
            if not did:
                break
            processed += 1
        return processed

    async def sweep_expired_offers(self, now: float | None = None) -> int:
        ts = time.time() if now is None else now
        events: list[dict[str, Any]] = []
        expired_count = 0

        with self.db.transaction() as conn:
            expired_rows = conn.execute(
                """
                SELECT id, order_id, rider_id FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at <= ?
                """,
                (ts,),
            ).fetchall()
            if not expired_rows:
                return 0

            for row in expired_rows:
                cur = conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (ts, row["id"]),
                )
                if cur.rowcount != 1:
                    continue
                expired_count += 1
                self.offers_expired += 1
                # Enqueue re-dispatch if order still unassigned & READY
                ord_row = conn.execute(
                    "SELECT status, assigned_rider_id FROM orders WHERE id = ?",
                    (row["order_id"],),
                ).fetchone()
                if ord_row and ord_row["status"] == "READY" and ord_row["assigned_rider_id"] is None:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO dispatch_jobs (order_id, status, attempt, run_after, created_at, updated_at)
                        VALUES (?, 'PENDING', 0, ?, ?, ?)
                        """,
                        (row["order_id"], ts, ts, ts),
                    )
                events.append(
                    append_order_event(
                        conn,
                        row["order_id"],
                        "dispatch",
                        {
                            "order_id": row["order_id"],
                            "action": "OFFER_EXPIRED",
                            "offer_id": row["id"],
                            "rider_id": row["rider_id"],
                        },
                        created_at=ts,
                    )
                )

        if events:
            self.dispatch_event.set()
            for evt in events:
                await self.realtime.publish(evt["order_id"], "dispatch", evt["payload"], seq=evt["seq"])
        return expired_count

    async def accept_offer(self, rider_id: str, offer_id: str, actor: Actor) -> dict[str, Any]:
        """Atomically accept a dispatch offer under concurrency.

        Invariants enforced inside a single BEGIN IMMEDIATE transaction:
        1. Offer exists, belongs to rider_id, is PENDING, and expires_at > now.
        2. Rider active_orders_count < capacity (conditional UPDATE rowcount == 1).
        3. Order is READY and assigned_rider_id IS NULL (conditional UPDATE rowcount == 1).
        4. All other PENDING offers for the order are SUPERSEDED.
        """
        if actor.role != "admin" and not (actor.role == "rider" and actor.id == rider_id):
            raise AppError(403, "FORBIDDEN", "You can only accept offers addressed to you")

        now = time.time()
        error_to_raise: AppError | None = None
        should_redispatch = False
        result: dict[str, Any] | None = None
        realtime_event: dict[str, Any] | None = None

        with self.db.transaction() as conn:
            offer = conn.execute(
                "SELECT * FROM dispatch_offers WHERE id = ? AND rider_id = ?",
                (offer_id, rider_id),
            ).fetchone()
            if offer is None:
                error_to_raise = AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found for rider '{rider_id}'")
            elif offer["status"] != "PENDING":
                error_to_raise = AppError(
                    409,
                    "OFFER_NOT_PENDING",
                    f"Offer '{offer_id}' is already '{offer['status']}'",
                    {"offer_status": offer["status"]},
                )
            elif offer["expires_at"] <= now:
                # Commit EXPIRED state and immediately enqueue re-dispatch!
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (now, offer_id),
                )
                ord_check = conn.execute(
                    "SELECT status, assigned_rider_id FROM orders WHERE id = ?",
                    (offer["order_id"],),
                ).fetchone()
                if ord_check and ord_check["status"] == "READY" and ord_check["assigned_rider_id"] is None:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO dispatch_jobs (order_id, status, attempt, run_after, created_at, updated_at)
                        VALUES (?, 'PENDING', 0, ?, ?, ?)
                        """,
                        (offer["order_id"], now, now, now),
                    )
                    should_redispatch = True
                self.offers_expired += 1
                error_to_raise = AppError(
                    409,
                    "OFFER_EXPIRED",
                    "Offer acceptance window (30s) has expired; order is being re-dispatched",
                    {"offer_id": offer_id, "order_id": offer["order_id"], "expired_at": offer["expires_at"]},
                )
            else:
                order_id = offer["order_id"]

                # Conditional rider capacity increment (enforces active_orders_count <= capacity)
                r_cur = conn.execute(
                    """
                    UPDATE riders
                    SET active_orders_count = active_orders_count + 1, updated_at = ?
                    WHERE id = ? AND active_orders_count < capacity
                    """,
                    (now, rider_id),
                )
                if r_cur.rowcount != 1:
                    r_info = conn.execute(
                        "SELECT capacity, active_orders_count FROM riders WHERE id = ?",
                        (rider_id,),
                    ).fetchone()
                    error_to_raise = AppError(
                        409,
                        "RIDER_AT_CAPACITY",
                        "Rider is already at maximum carrying capacity",
                        {
                            "active_orders": r_info["active_orders_count"] if r_info else None,
                            "capacity": r_info["capacity"] if r_info else None,
                        },
                    )
                else:
                    # Check batching linkage if rider already carried another active order
                    batch_group_id = None
                    is_batched = bool(offer["is_batched"])
                    existing_active = conn.execute(
                        """
                        SELECT id, batch_group_id FROM orders
                        WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
                        LIMIT 1
                        """,
                        (rider_id,),
                    ).fetchone()
                    if existing_active is not None:
                        is_batched = True
                        batch_group_id = existing_active["batch_group_id"] or f"batch_{uuid.uuid4().hex[:12]}"

                    # Conditional order claim (enforces ZERO double assignment)
                    o_cur = conn.execute(
                        """
                        UPDATE orders
                        SET assigned_rider_id = ?, is_batched = ?, batch_group_id = ?,
                            assigned_at = ?, status_version = status_version + 1, updated_at = ?
                        WHERE id = ? AND assigned_rider_id IS NULL AND status = 'READY'
                        """,
                        (rider_id, 1 if is_batched else 0, batch_group_id, now, now, order_id),
                    )
                    if o_cur.rowcount != 1:
                        # Roll back rider load increment manually inside this tx (since we return cleanly to commit errors)
                        conn.execute(
                            "UPDATE riders SET active_orders_count = MAX(0, active_orders_count - 1), updated_at = ? WHERE id = ?",
                            (now, rider_id),
                        )
                        conn.execute(
                            "UPDATE dispatch_offers SET status = 'SUPERSEDED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                            (now, offer_id),
                        )
                        error_to_raise = AppError(
                            409,
                            "ORDER_ALREADY_ASSIGNED",
                            "Order is already assigned to another rider or is no longer READY",
                            {"order_id": order_id},
                        )
                    else:
                        if existing_active is not None and batch_group_id is not None:
                            conn.execute(
                                "UPDATE orders SET is_batched = 1, batch_group_id = ?, updated_at = ? WHERE id = ?",
                                (batch_group_id, now, existing_active["id"]),
                            )
                        # Conditional offer accept
                        off_cur = conn.execute(
                            """
                            UPDATE dispatch_offers
                            SET status = 'ACCEPTED', responded_at = ?
                            WHERE id = ? AND status = 'PENDING' AND expires_at > ?
                            """,
                            (now, offer_id, now),
                        )
                        if off_cur.rowcount != 1:
                            raise RuntimeError("Concurrent offer state conflict during accept")

                        # Supersede any other offers & mark queued jobs done
                        conn.execute(
                            """
                            UPDATE dispatch_offers
                            SET status = 'SUPERSEDED', responded_at = ?
                            WHERE order_id = ? AND id != ? AND status = 'PENDING'
                            """,
                            (now, order_id, offer_id),
                        )
                        conn.execute(
                            """
                            UPDATE dispatch_jobs
                            SET status = 'DONE', updated_at = ?
                            WHERE order_id = ? AND status IN ('PENDING', 'PROCESSING')
                            """,
                            (now, order_id),
                        )

                        ord_row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                        r_row = conn.execute(
                            "SELECT capacity, active_orders_count, last_lat, last_lng, speed_kmh FROM riders WHERE id = ?",
                            (rider_id,),
                        ).fetchone()
                        loc = self.spatial.get(rider_id)
                        rlat = loc.lat if loc else r_row["last_lat"]
                        rlng = loc.lng if loc else r_row["last_lng"]
                        rspeed = loc.speed_kmh if loc else r_row["speed_kmh"]

                        eta_s = estimate_eta_seconds(
                            status="READY",
                            pickup_lat=ord_row["pickup_lat"],
                            pickup_lng=ord_row["pickup_lng"],
                            dropoff_lat=ord_row["dropoff_lat"],
                            dropoff_lng=ord_row["dropoff_lng"],
                            rider_lat=rlat,
                            rider_lng=rlng,
                            rider_speed_kmh=rspeed,
                            surge_multiplier=ord_row["surge_multiplier"],
                            default_city_speed_kmh=self.settings.default_city_speed_kmh,
                            road_distance_factor=self.settings.road_distance_factor,
                            pickup_dwell_seconds=self.settings.pickup_dwell_seconds,
                            now=now,
                        )
                        conn.execute("UPDATE orders SET eta_seconds = ? WHERE id = ?", (eta_s, order_id))

                        realtime_event = append_order_event(
                            conn,
                            order_id,
                            "assigned",
                            {
                                "order_id": order_id,
                                "rider_id": rider_id,
                                "offer_id": offer_id,
                                "status": "READY",
                                "is_batched": is_batched,
                                "batch_group_id": batch_group_id,
                                "eta_seconds": eta_s,
                                "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
                                "rider_location": {"lat": rlat, "lng": rlng} if rlat is not None else None,
                            },
                            created_at=now,
                        )
                        self.offers_accepted += 1
                        if is_batched:
                            self.batched_assignments += 1

                        result = {
                            "offer_id": offer_id,
                            "order_id": order_id,
                            "rider_id": rider_id,
                            "status": "ACCEPTED",
                            "is_batched": is_batched,
                            "batch_group_id": batch_group_id,
                            "eta_seconds": eta_s,
                            "rider_active_orders": int(r_row["active_orders_count"]),
                            "rider_capacity": int(r_row["capacity"]),
                        }

        if should_redispatch:
            self.dispatch_event.set()
        if error_to_raise is not None:
            raise error_to_raise

        if realtime_event is not None:
            await self.realtime.publish(
                realtime_event["order_id"],
                "assigned",
                realtime_event["payload"],
                seq=realtime_event["seq"],
            )
        return result  # type: ignore[return-value]

    async def reject_offer(self, rider_id: str, offer_id: str, actor: Actor) -> dict[str, Any]:
        if actor.role != "admin" and not (actor.role == "rider" and actor.id == rider_id):
            raise AppError(403, "FORBIDDEN", "You can only reject offers addressed to you")

        now = time.time()
        event: dict[str, Any] | None = None
        order_id: str | None = None

        with self.db.transaction() as conn:
            offer = conn.execute(
                "SELECT * FROM dispatch_offers WHERE id = ? AND rider_id = ?",
                (offer_id, rider_id),
            ).fetchone()
            if offer is None:
                raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
            if offer["status"] != "PENDING":
                raise AppError(409, "OFFER_NOT_PENDING", f"Offer '{offer_id}' is already '{offer['status']}'")

            order_id = offer["order_id"]
            conn.execute(
                "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                (now, offer_id),
            )
            ord_check = conn.execute(
                "SELECT status, assigned_rider_id FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            if ord_check and ord_check["status"] == "READY" and ord_check["assigned_rider_id"] is None:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO dispatch_jobs (order_id, status, attempt, run_after, created_at, updated_at)
                    VALUES (?, 'PENDING', 0, ?, ?, ?)
                    """,
                    (order_id, now, now, now),
                )
            event = append_order_event(
                conn,
                order_id,
                "dispatch",
                {
                    "order_id": order_id,
                    "action": "OFFER_REJECTED",
                    "offer_id": offer_id,
                    "rider_id": rider_id,
                },
                created_at=now,
            )
            self.offers_rejected += 1

        self.dispatch_event.set()
        if event is not None:
            await self.realtime.publish(event["order_id"], "dispatch", event["payload"], seq=event["seq"])
        return {"ok": True, "offer_id": offer_id, "order_id": order_id, "status": "REJECTED"}
