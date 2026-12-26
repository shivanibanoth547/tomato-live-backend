from __future__ import annotations

import math
import time
import uuid

from app.db import Database
from app.geo import SpatialStore
from app.schemas import EvalActorsRequest
from app.security import create_access_token


class EvalHookService:
    """Seeds isolated actors (riders, restaurants, customers) for automated evaluation tests."""

    def __init__(self, db: Database, spatial: SpatialStore) -> None:
        self.db = db
        self.spatial = spatial

    def seed_actors(self, payload: EvalActorsRequest) -> dict:
        now = time.time()
        base_lat = payload.near.lat
        base_lng = payload.near.lng

        riders_out = []
        restaurants_out = []
        customers_out = []

        rider_locs_to_seed: list[tuple[str, float, float]] = []

        with self.db.transaction() as conn:
            for i in range(payload.riders):
                rid = f"rider_{uuid.uuid4().hex[:12]}"
                # Spread riders evenly in a small ring (100m - 600m) around `near`
                angle = (2 * math.pi * i) / max(1, payload.riders)
                radius_deg = 0.001 + (i % 5) * 0.0008
                rlat = base_lat + math.sin(angle) * radius_deg
                rlng = base_lng + math.cos(angle) * radius_deg
                conn.execute(
                    "INSERT INTO actors (id, role, name, email, password_hash, lat, lng, created_at) VALUES (?, 'rider', ?, NULL, NULL, ?, ?, ?)",
                    (rid, f"Eval Rider {i + 1}", rlat, rlng, now),
                )
                conn.execute(
                    """
                    INSERT INTO riders (id, capacity, active_orders_count, is_online, is_available, last_lat, last_lng, last_seen_at, updated_at)
                    VALUES (?, ?, 0, 1, 1, ?, ?, ?, ?)
                    """,
                    (rid, payload.rider_capacity, rlat, rlng, now, now),
                )
                rider_locs_to_seed.append((rid, rlat, rlng))
                riders_out.append(
                    {
                        "id": rid,
                        "token": create_access_token(rid, "rider"),
                        "capacity": payload.rider_capacity,
                    }
                )

            for i in range(payload.restaurants):
                rest_id = f"rest_{uuid.uuid4().hex[:12]}"
                angle = (2 * math.pi * i) / max(1, payload.restaurants)
                rlat = base_lat + math.sin(angle) * 0.0005
                rlng = base_lng + math.cos(angle) * 0.0005
                conn.execute(
                    "INSERT INTO actors (id, role, name, email, password_hash, lat, lng, created_at) VALUES (?, 'restaurant', ?, NULL, NULL, ?, ?, ?)",
                    (rest_id, f"Eval Restaurant {i + 1}", rlat, rlng, now),
                )
                restaurants_out.append(
                    {
                        "id": rest_id,
                        "token": create_access_token(rest_id, "restaurant"),
                    }
                )

            for i in range(payload.customers):
                cid = f"cust_{uuid.uuid4().hex[:12]}"
                conn.execute(
                    "INSERT INTO actors (id, role, name, email, password_hash, lat, lng, created_at) VALUES (?, 'customer', ?, NULL, NULL, ?, ?, ?)",
                    (cid, f"Eval Customer {i + 1}", base_lat, base_lng, now),
                )
                customers_out.append(
                    {
                        "id": cid,
                        "token": create_access_token(cid, "customer"),
                    }
                )

        # Register seeded riders in hot SpatialStore immediately
        for rid, rlat, rlng in rider_locs_to_seed:
            self.spatial.upsert(rid, rlat, rlng, timestamp=now)

        return {
            "riders": riders_out,
            "restaurants": restaurants_out,
            "customers": customers_out,
        }
