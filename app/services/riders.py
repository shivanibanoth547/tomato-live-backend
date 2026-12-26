from __future__ import annotations

import asyncio
import time
from typing import Any

from app.config import Settings
from app.db import Database, append_order_event
from app.errors import AppError
from app.geo import SpatialStore, estimate_eta_seconds
from app.realtime import RealtimeHub
from app.schemas import RiderLocationPingRequest
from app.security import Actor


class RiderService:
    def __init__(
        self,
        db: Database,
        spatial: SpatialStore,
        realtime: RealtimeHub,
        settings: Settings,
        dispatch_event: asyncio.Event,
    ) -> None:
        self.db = db
        self.spatial = spatial
        self.realtime = realtime
        self.settings = settings
        self.dispatch_event = dispatch_event
        self.flushed_writes: int = 0
        self.offline_transitions: int = 0

    def _ensure_rider_exists(self, rider_id: str) -> dict[str, Any]:
        with self.db.read() as conn:
            row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
        if row is None:
            raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
        return dict(row)

    def _authorize_rider(self, rider_id: str, actor: Actor) -> None:
        if actor.role == "admin":
            return
        if actor.role == "rider" and actor.id == rider_id:
            return
        raise AppError(403, "FORBIDDEN", "You can only access your own rider resource")

    async def ingest_location(
        self,
        rider_id: str,
        payload: RiderLocationPingRequest,
        actor: Actor,
    ) -> dict[str, Any]:
        self._authorize_rider(rider_id, actor)
        rider = self._ensure_rider_exists(rider_id)

        now = time.time()
        ping_ts = payload.timestamp if payload.timestamp is not None else now
        # Guard against far-future timestamps breaking offline detection
        if ping_ts > now + 30.0:
            ping_ts = now

        # Hot write goes to SpatialStore (O(1) memory-grid or Redis GEO)
        loc = self.spatial.upsert(
            rider_id=rider_id,
            lat=payload.lat,
            lng=payload.lng,
            heading=payload.heading,
            speed_kmh=payload.speed_kmh,
            timestamp=ping_ts,
        )

        # If rider was previously offline in DB, mark online immediately & wake dispatcher
        was_offline = not bool(rider["is_online"])
        if was_offline:
            with self.db.transaction() as conn:
                conn.execute(
                    """
                    UPDATE riders
                    SET is_online = 1, last_lat = ?, last_lng = ?, heading = ?, speed_kmh = ?,
                        last_seen_at = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (loc.lat, loc.lng, loc.heading, loc.speed_kmh, loc.last_seen_at, now, rider_id),
                )
            self.dispatch_event.set()

        # Fanout live location + recalculated ETA to all active orders assigned to this rider
        active_orders: list[dict[str, Any]] = []
        with self.db.read() as conn:
            rows = conn.execute(
                """
                SELECT id, status, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
                       prep_seconds, accepted_at, surge_multiplier
                FROM orders
                WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
                """,
                (rider_id,),
            ).fetchall()
            active_orders = [dict(r) for r in rows]

        updated_etas: dict[str, int | None] = {}
        for order in active_orders:
            eta_s = estimate_eta_seconds(
                status=order["status"],
                pickup_lat=order["pickup_lat"],
                pickup_lng=order["pickup_lng"],
                dropoff_lat=order["dropoff_lat"],
                dropoff_lng=order["dropoff_lng"],
                rider_lat=loc.lat,
                rider_lng=loc.lng,
                rider_speed_kmh=loc.speed_kmh,
                prep_seconds=order["prep_seconds"],
                accepted_at=order["accepted_at"],
                surge_multiplier=order["surge_multiplier"],
                default_city_speed_kmh=self.settings.default_city_speed_kmh,
                road_distance_factor=self.settings.road_distance_factor,
                pickup_dwell_seconds=self.settings.pickup_dwell_seconds,
                now=now,
            )
            updated_etas[order["id"]] = eta_s
            await self.realtime.publish(
                order["id"],
                "location",
                {
                    "order_id": order["id"],
                    "rider_id": rider_id,
                    "status": order["status"],
                    "lat": loc.lat,
                    "lng": loc.lng,
                    "heading": loc.heading,
                    "speed_kmh": loc.speed_kmh,
                    "eta_seconds": eta_s,
                    "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
                    "timestamp": loc.last_seen_at,
                },
            )

        return {
            "ok": True,
            "rider_id": rider_id,
            "lat": loc.lat,
            "lng": loc.lng,
            "is_online": True,
            "last_seen_at": loc.last_seen_at,
            "active_orders_updated": len(updated_etas),
            "etas_seconds": updated_etas,
        }

    def set_availability(self, rider_id: str, is_available: bool, actor: Actor) -> dict[str, Any]:
        self._authorize_rider(rider_id, actor)
        self._ensure_rider_exists(rider_id)
        now = time.time()
        with self.db.transaction() as conn:
            conn.execute(
                "UPDATE riders SET is_available = ?, updated_at = ? WHERE id = ?",
                (1 if is_available else 0, now, rider_id),
            )
        if is_available:
            self.dispatch_event.set()
        return {"rider_id": rider_id, "is_available": is_available}

    def flush_dirty_locations(self) -> int:
        """Write-behind batch flush from SpatialStore to SQLite (scales 5s pings smoothly)."""
        dirty = self.spatial.pop_dirty()
        if not dirty:
            return 0
        now = time.time()
        with self.db.transaction() as conn:
            conn.executemany(
                """
                UPDATE riders
                SET last_lat = ?, last_lng = ?, heading = ?, speed_kmh = ?,
                    last_seen_at = ?, is_online = 1, updated_at = ?
                WHERE id = ?
                """,
                [
                    (loc.lat, loc.lng, loc.heading, loc.speed_kmh, loc.last_seen_at, now, loc.rider_id)
                    for loc in dirty
                ],
            )
        self.flushed_writes += len(dirty)
        return len(dirty)

    async def sweep_offline_riders(self, now: float | None = None) -> list[str]:
        """Mark riders silent for > RIDER_OFFLINE_SECONDS (60s) offline and requeue their pending offers."""
        ts = time.time() if now is None else now
        cutoff = ts - self.settings.rider_offline_seconds

        # Flush dirty locations first so DB reflects latest pings
        self.flush_dirty_locations()

        expired_in_store = set(self.spatial.pop_expired(self.settings.rider_offline_seconds, now=ts))
        offline_ids: list[str] = []
        requeued_events: list[dict[str, Any]] = []

        with self.db.transaction() as conn:
            db_stale_rows = conn.execute(
                """
                SELECT id FROM riders
                WHERE is_online = 1 AND (last_seen_at IS NULL OR last_seen_at < ?)
                """,
                (cutoff,),
            ).fetchall()
            all_offline = sorted(expired_in_store | {r["id"] for r in db_stale_rows})
            if not all_offline:
                return []

            placeholders = ",".join("?" for _ in all_offline)
            conn.execute(
                f"UPDATE riders SET is_online = 0, updated_at = ? WHERE id IN ({placeholders})",
                (ts, *all_offline),
            )
            offline_ids = all_offline

            # Expire any PENDING offers held by riders who just went offline and re-dispatch their orders
            pending_offers = conn.execute(
                f"""
                SELECT id, order_id, rider_id FROM dispatch_offers
                WHERE status = 'PENDING' AND rider_id IN ({placeholders})
                """,
                tuple(all_offline),
            ).fetchall()
            for offer in pending_offers:
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (ts, offer["id"]),
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO dispatch_jobs (order_id, status, attempt, run_after, created_at, updated_at)
                    VALUES (?, 'PENDING', 0, ?, ?, ?)
                    """,
                    (offer["order_id"], ts, ts, ts),
                )
                evt = append_order_event(
                    conn,
                    offer["order_id"],
                    "dispatch",
                    {
                        "order_id": offer["order_id"],
                        "action": "OFFER_EXPIRED_RIDER_OFFLINE",
                        "offer_id": offer["id"],
                        "rider_id": offer["rider_id"],
                    },
                    created_at=ts,
                )
                requeued_events.append(evt)

        self.offline_transitions += len(offline_ids)
        if requeued_events:
            self.dispatch_event.set()
            for evt in requeued_events:
                await self.realtime.publish(evt["order_id"], "dispatch", evt["payload"], seq=evt["seq"])
        return offline_ids

    def nearby_riders(self, lat: float, lng: float, radius_km: float) -> list[dict[str, Any]]:
        hits = self.spatial.nearby(lat, lng, radius_km, self.settings.rider_offline_seconds)
        if not hits:
            return []
        ids = [loc.rider_id for loc, _ in hits]
        placeholders = ",".join("?" for _ in ids)
        with self.db.read() as conn:
            rows = conn.execute(
                f"SELECT id, capacity, active_orders_count, is_online, is_available FROM riders WHERE id IN ({placeholders})",
                tuple(ids),
            ).fetchall()
        meta = {r["id"]: dict(r) for r in rows}
        return [
            {
                "rider_id": loc.rider_id,
                "lat": loc.lat,
                "lng": loc.lng,
                "distance_km": round(dist, 3),
                "last_seen_at": loc.last_seen_at,
                "capacity": meta.get(loc.rider_id, {}).get("capacity"),
                "active_orders_count": meta.get(loc.rider_id, {}).get("active_orders_count"),
                "is_available": bool(meta.get(loc.rider_id, {}).get("is_available", 1)),
            }
            for loc, dist in hits
        ]
