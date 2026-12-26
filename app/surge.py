from __future__ import annotations

import time
from typing import Any

from app.db import Database
from app.geo import SpatialStore, zone_key


class SurgeEngine:
    """Computes live zone surge multipliers from demand/supply ratio + admin overrides."""

    def __init__(self, db: Database, spatial: SpatialStore, rider_offline_seconds: int) -> None:
        self.db = db
        self.spatial = spatial
        self.rider_offline_seconds = rider_offline_seconds

    def get_multiplier(self, lat: float, lng: float, now: float | None = None) -> float:
        ts = time.time() if now is None else now
        zk = zone_key(lat, lng)

        # 1. Check active admin override for zone or global '*'
        with self.db.read() as conn:
            override = conn.execute(
                """
                SELECT multiplier, expires_at FROM surge_overrides
                WHERE zone_key IN (?, '*')
                  AND (expires_at IS NULL OR expires_at > ?)
                ORDER BY CASE WHEN zone_key = ? THEN 0 ELSE 1 END
                LIMIT 1
                """,
                (zk, ts, zk),
            ).fetchone()
            if override is not None:
                return round(float(override["multiplier"]), 2)

            # 2. Compute live demand (active unassigned READY/ACCEPTED orders in zone)
            rows = conn.execute(
                """
                SELECT pickup_lat, pickup_lng FROM orders
                WHERE status IN ('ACCEPTED', 'READY') AND assigned_rider_id IS NULL
                """
            ).fetchall()

        demand = sum(1 for r in rows if zone_key(r["pickup_lat"], r["pickup_lng"]) == zk)
        nearby = self.spatial.nearby(lat, lng, radius_km=3.0, max_age_seconds=self.rider_offline_seconds, now=ts)
        supply = max(1, len(nearby))

        ratio = demand / supply
        if ratio <= 1.0:
            return 1.0
        if ratio <= 1.5:
            return 1.2
        if ratio <= 2.5:
            return 1.5
        if ratio <= 4.0:
            return 1.8
        return 2.2

    def set_override(
        self,
        zone: str,
        multiplier: float,
        reason: str | None = None,
        duration_seconds: int | None = None,
    ) -> dict[str, Any]:
        now = time.time()
        expires_at = (now + duration_seconds) if duration_seconds else None
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO surge_overrides (zone_key, multiplier, reason, expires_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(zone_key) DO UPDATE SET
                    multiplier = excluded.multiplier,
                    reason = excluded.reason,
                    expires_at = excluded.expires_at,
                    updated_at = excluded.updated_at
                """,
                (zone, multiplier, reason, expires_at, now),
            )
        return {
            "zone_key": zone,
            "multiplier": multiplier,
            "reason": reason,
            "expires_at": expires_at,
            "updated_at": now,
        }

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        ts = time.time() if now is None else now
        zones: dict[str, dict[str, Any]] = {}
        with self.db.read() as conn:
            rows = conn.execute(
                """
                SELECT pickup_lat, pickup_lng FROM orders
                WHERE status IN ('ACCEPTED', 'READY') AND assigned_rider_id IS NULL
                """
            ).fetchall()
            overrides = conn.execute(
                "SELECT zone_key, multiplier, reason, expires_at FROM surge_overrides WHERE expires_at IS NULL OR expires_at > ?",
                (ts,),
            ).fetchall()

        for r in rows:
            zk = zone_key(r["pickup_lat"], r["pickup_lng"])
            entry = zones.setdefault(zk, {"pending_demand": 0, "lat": r["pickup_lat"], "lng": r["pickup_lng"]})
            entry["pending_demand"] += 1

        for zk, entry in zones.items():
            entry["multiplier"] = self.get_multiplier(entry["lat"], entry["lng"], now=ts)

        return {
            "zones": zones,
            "overrides": [dict(o) for o in overrides],
            "generated_at": ts,
        }
