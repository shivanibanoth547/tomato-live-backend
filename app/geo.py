from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass
from typing import Protocol

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    rlat1 = math.radians(lat1)
    rlat2 = math.radians(lat2)
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(rlat1) * math.cos(rlat2) * math.sin(dlng / 2) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def zone_key(lat: float, lng: float, cell_deg: float = 0.02) -> str:
    """Coarse ~2.2km grid cell for surge pricing and demand/supply buckets."""
    return f"{int(math.floor(lat / cell_deg))}:{int(math.floor(lng / cell_deg))}"


def route_direction_cosine(
    p1_lat: float,
    p1_lng: float,
    d1_lat: float,
    d1_lng: float,
    p2_lat: float,
    p2_lng: float,
    d2_lat: float,
    d2_lng: float,
) -> float:
    """Cosine similarity of two pickup->dropoff vectors (1.0 = same direction)."""
    v1x = d1_lng - p1_lng
    v1y = d1_lat - p1_lat
    v2x = d2_lng - p2_lng
    v2y = d2_lat - p2_lat
    n1 = math.hypot(v1x, v1y)
    n2 = math.hypot(v2x, v2y)
    if n1 == 0.0 or n2 == 0.0:
        return 1.0
    return (v1x * v2x + v1y * v2y) / (n1 * n2)


def estimate_eta_seconds(
    *,
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    rider_speed_kmh: float | None = None,
    prep_seconds: int = 600,
    accepted_at: float | None = None,
    surge_multiplier: float = 1.0,
    default_city_speed_kmh: float = 24.0,
    road_distance_factor: float = 1.3,
    pickup_dwell_seconds: int = 120,
    now: float | None = None,
) -> int | None:
    if status == "DELIVERED":
        return 0
    if status == "CANCELLED":
        return None

    ts = time.time() if now is None else now

    # Effective speed accounts for traffic surge (higher surge -> slightly slower speed)
    traffic_factor = 1.0 / max(1.0, min(1.6, 1.0 + (surge_multiplier - 1.0) * 0.25))
    base_speed = default_city_speed_kmh * traffic_factor
    if rider_speed_kmh is not None and 8.0 <= rider_speed_kmh <= 65.0:
        # Blend live rider speed with baseline city speed to avoid noisy spikes
        eff_speed = 0.45 * rider_speed_kmh + 0.55 * base_speed
    else:
        eff_speed = base_speed

    def travel_seconds(dist_km: float) -> int:
        road_km = dist_km * road_distance_factor
        return int(round((road_km / max(eff_speed, 5.0)) * 3600))

    pickup_to_dropoff = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    p2d_s = travel_seconds(pickup_to_dropoff)

    if status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            r2d = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
            return max(30, travel_seconds(r2d))
        return max(60, p2d_s)

    if status == "READY":
        if rider_lat is not None and rider_lng is not None:
            r2p = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
            return max(60, travel_seconds(r2p) + pickup_dwell_seconds + p2d_s)
        # No rider assigned yet: include expected dispatch wait
        return max(120, 120 + pickup_dwell_seconds + p2d_s)

    # PLACED or ACCEPTED: include remaining kitchen prep time
    if status == "ACCEPTED" and accepted_at is not None:
        elapsed_prep = max(0.0, ts - accepted_at)
        rem_prep = max(60, int(round(prep_seconds - elapsed_prep)))
    else:
        rem_prep = prep_seconds
    return rem_prep + pickup_dwell_seconds + p2d_s


@dataclass
class RiderLocation:
    rider_id: str
    lat: float
    lng: float
    heading: float | None = None
    speed_kmh: float | None = None
    last_seen_at: float = 0.0
    is_online: bool = True


class SpatialStore(Protocol):
    def upsert(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_kmh: float | None = None,
        timestamp: float | None = None,
    ) -> RiderLocation: ...

    def get(self, rider_id: str) -> RiderLocation | None: ...

    def remove(self, rider_id: str) -> None: ...

    def nearby(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        max_age_seconds: float,
        now: float | None = None,
    ) -> list[tuple[RiderLocation, float]]: ...

    def pop_expired(self, max_age_seconds: float, now: float | None = None) -> list[str]: ...

    def pop_dirty(self) -> list[RiderLocation]: ...

    def count_online(self, max_age_seconds: float, now: float | None = None) -> int: ...


class InMemoryGeoStore:
    """Grid-indexed in-memory geospatial store (0.01 deg ~ 1.11km cells).

    - O(1) location writes & heartbeat updates
    - Fast bounding-cell radius search sorted by exact Haversine distance
    - Built-in dirty buffer for write-behind DB flushing
    """

    CELL_DEG = 0.01

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._riders: dict[str, RiderLocation] = {}
        self._rider_cell: dict[str, tuple[int, int]] = {}
        self._cells: dict[tuple[int, int], set[str]] = {}
        self._dirty: set[str] = set()
        self.total_pings: int = 0

    @classmethod
    def _cell(cls, lat: float, lng: float) -> tuple[int, int]:
        return (int(math.floor(lat / cls.CELL_DEG)), int(math.floor(lng / cls.CELL_DEG)))

    def upsert(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_kmh: float | None = None,
        timestamp: float | None = None,
    ) -> RiderLocation:
        ts = time.time() if timestamp is None else timestamp
        loc = RiderLocation(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            heading=heading,
            speed_kmh=speed_kmh,
            last_seen_at=ts,
            is_online=True,
        )
        new_cell = self._cell(lat, lng)
        with self._lock:
            old_cell = self._rider_cell.get(rider_id)
            if old_cell is not None and old_cell != new_cell:
                bucket = self._cells.get(old_cell)
                if bucket is not None:
                    bucket.discard(rider_id)
                    if not bucket:
                        del self._cells[old_cell]
            self._cells.setdefault(new_cell, set()).add(rider_id)
            self._rider_cell[rider_id] = new_cell
            self._riders[rider_id] = loc
            self._dirty.add(rider_id)
            self.total_pings += 1
        return loc

    def get(self, rider_id: str) -> RiderLocation | None:
        with self._lock:
            return self._riders.get(rider_id)

    def remove(self, rider_id: str) -> None:
        with self._lock:
            cell = self._rider_cell.pop(rider_id, None)
            if cell is not None:
                bucket = self._cells.get(cell)
                if bucket is not None:
                    bucket.discard(rider_id)
                    if not bucket:
                        del self._cells[cell]
            self._riders.pop(rider_id, None)
            self._dirty.discard(rider_id)

    def nearby(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        max_age_seconds: float,
        now: float | None = None,
    ) -> list[tuple[RiderLocation, float]]:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        # Degree spans for bounding box around query point
        lat_deg_span = radius_km / 110.574
        cos_lat = max(0.01, math.cos(math.radians(lat)))
        lng_deg_span = radius_km / (111.320 * cos_lat)

        min_cx = int(math.floor((lat - lat_deg_span) / self.CELL_DEG))
        max_cx = int(math.floor((lat + lat_deg_span) / self.CELL_DEG))
        min_cy = int(math.floor((lng - lng_deg_span) / self.CELL_DEG))
        max_cy = int(math.floor((lng + lng_deg_span) / self.CELL_DEG))

        results: list[tuple[RiderLocation, float]] = []
        with self._lock:
            for cx in range(min_cx, max_cx + 1):
                for cy in range(min_cy, max_cy + 1):
                    bucket = self._cells.get((cx, cy))
                    if not bucket:
                        continue
                    for rid in bucket:
                        loc = self._riders.get(rid)
                        if loc is None or loc.last_seen_at < cutoff:
                            continue
                        dist = haversine_km(lat, lng, loc.lat, loc.lng)
                        if dist <= radius_km:
                            results.append((loc, dist))

        results.sort(key=lambda pair: pair[1])
        return results

    def pop_expired(self, max_age_seconds: float, now: float | None = None) -> list[str]:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        expired: list[str] = []
        with self._lock:
            for rid, loc in list(self._riders.items()):
                if loc.last_seen_at < cutoff:
                    expired.append(rid)
            for rid in expired:
                self.remove(rid)
        return expired

    def pop_dirty(self) -> list[RiderLocation]:
        with self._lock:
            dirty_ids = list(self._dirty)
            self._dirty.clear()
            return [self._riders[rid] for rid in dirty_ids if rid in self._riders]

    def count_online(self, max_age_seconds: float, now: float | None = None) -> int:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        with self._lock:
            return sum(1 for loc in self._riders.values() if loc.last_seen_at >= cutoff)


class RedisGeoStore:
    """Optional Redis GEO backend (activated when REDIS_URL is configured).

    Uses GEOADD, GEOSEARCH, and a ZSET heartbeat index for O(log N) offline sweeps.
    """

    GEO_KEY = "tomato:riders:geo"
    SEEN_KEY = "tomato:riders:seen"
    META_PREFIX = "tomato:riders:meta:"

    def __init__(self, redis_url: str) -> None:
        import redis  # local import so redis is optional at runtime

        self._client = redis.Redis.from_url(redis_url, decode_responses=True)
        self._dirty_lock = threading.RLock()
        self._dirty: dict[str, RiderLocation] = {}
        self.total_pings: int = 0

    def upsert(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_kmh: float | None = None,
        timestamp: float | None = None,
    ) -> RiderLocation:
        ts = time.time() if timestamp is None else timestamp
        pipe = self._client.pipeline(transaction=False)
        pipe.geoadd(self.GEO_KEY, (lng, lat, rider_id))
        pipe.zadd(self.SEEN_KEY, {rider_id: ts})
        pipe.hset(
            f"{self.META_PREFIX}{rider_id}",
            mapping={
                "lat": str(lat),
                "lng": str(lng),
                "heading": "" if heading is None else str(heading),
                "speed_kmh": "" if speed_kmh is None else str(speed_kmh),
                "last_seen_at": str(ts),
            },
        )
        pipe.execute()

        loc = RiderLocation(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            heading=heading,
            speed_kmh=speed_kmh,
            last_seen_at=ts,
            is_online=True,
        )
        with self._dirty_lock:
            self._dirty[rider_id] = loc
            self.total_pings += 1
        return loc

    def get(self, rider_id: str) -> RiderLocation | None:
        data = self._client.hgetall(f"{self.META_PREFIX}{rider_id}")
        if not data:
            return None
        return RiderLocation(
            rider_id=rider_id,
            lat=float(data["lat"]),
            lng=float(data["lng"]),
            heading=float(data["heading"]) if data.get("heading") else None,
            speed_kmh=float(data["speed_kmh"]) if data.get("speed_kmh") else None,
            last_seen_at=float(data["last_seen_at"]),
            is_online=True,
        )

    def remove(self, rider_id: str) -> None:
        pipe = self._client.pipeline(transaction=False)
        pipe.zrem(self.GEO_KEY, rider_id)
        pipe.zrem(self.SEEN_KEY, rider_id)
        pipe.delete(f"{self.META_PREFIX}{rider_id}")
        pipe.execute()

    def nearby(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        max_age_seconds: float,
        now: float | None = None,
    ) -> list[tuple[RiderLocation, float]]:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        hits = self._client.geosearch(
            self.GEO_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            withdist=True,
            withcoord=True,
            sort="ASC",
        )
        results: list[tuple[RiderLocation, float]] = []
        for rider_id, dist_km, (rlng, rlat) in hits:
            seen = self._client.zscore(self.SEEN_KEY, rider_id)
            if seen is None or float(seen) < cutoff:
                continue
            loc = RiderLocation(
                rider_id=rider_id,
                lat=float(rlat),
                lng=float(rlng),
                last_seen_at=float(seen),
                is_online=True,
            )
            results.append((loc, float(dist_km)))
        return results

    def pop_expired(self, max_age_seconds: float, now: float | None = None) -> list[str]:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        expired = self._client.zrangebyscore(self.SEEN_KEY, "-inf", cutoff)
        if expired:
            pipe = self._client.pipeline(transaction=False)
            pipe.zrem(self.GEO_KEY, *expired)
            pipe.zrem(self.SEEN_KEY, *expired)
            for rid in expired:
                pipe.delete(f"{self.META_PREFIX}{rid}")
            pipe.execute()
        return list(expired)

    def pop_dirty(self) -> list[RiderLocation]:
        with self._dirty_lock:
            items = list(self._dirty.values())
            self._dirty.clear()
            return items

    def count_online(self, max_age_seconds: float, now: float | None = None) -> int:
        ts = time.time() if now is None else now
        cutoff = ts - max_age_seconds
        return int(self._client.zcount(self.SEEN_KEY, cutoff, "+inf"))


def create_spatial_store(redis_url: str) -> tuple[SpatialStore, str]:
    if redis_url:
        try:
            store = RedisGeoStore(redis_url)
            store._client.ping()
            return store, "redis-geo"
        except Exception:
            pass
    return InMemoryGeoStore(), "memory-grid"
