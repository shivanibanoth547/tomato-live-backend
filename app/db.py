from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 10000;

CREATE TABLE IF NOT EXISTS actors (
    id TEXT PRIMARY KEY,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name TEXT NOT NULL,
    email TEXT UNIQUE,
    password_hash TEXT,
    lat REAL,
    lng REAL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS riders (
    id TEXT PRIMARY KEY REFERENCES actors(id) ON DELETE CASCADE,
    capacity INTEGER NOT NULL DEFAULT 2 CHECK (capacity >= 1),
    active_orders_count INTEGER NOT NULL DEFAULT 0 CHECK (active_orders_count >= 0 AND active_orders_count <= capacity),
    is_online INTEGER NOT NULL DEFAULT 0,
    is_available INTEGER NOT NULL DEFAULT 1,
    last_lat REAL,
    last_lng REAL,
    heading REAL,
    speed_kmh REAL,
    last_seen_at REAL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_riders_online_seen ON riders(is_online, last_seen_at);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES actors(id),
    restaurant_id TEXT NOT NULL REFERENCES actors(id),
    status TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    status_version INTEGER NOT NULL DEFAULT 1,
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    total REAL NOT NULL CHECK (total >= 0),
    currency TEXT NOT NULL DEFAULT 'INR',
    items_json TEXT NOT NULL,
    pickup_lat REAL NOT NULL,
    pickup_lng REAL NOT NULL,
    dropoff_lat REAL NOT NULL,
    dropoff_lng REAL NOT NULL,
    assigned_rider_id TEXT REFERENCES riders(id),
    batch_group_id TEXT,
    is_batched INTEGER NOT NULL DEFAULT 0,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    eta_seconds INTEGER,
    prep_seconds INTEGER NOT NULL DEFAULT 600,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    cancellation_reason TEXT,
    notes TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    paid_at REAL,
    accepted_at REAL,
    ready_at REAL,
    assigned_at REAL,
    picked_up_at REAL,
    delivered_at REAL,
    cancelled_at REAL,
    UNIQUE(customer_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS ix_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS ix_orders_customer ON orders(customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_orders_restaurant ON orders(restaurant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_orders_rider_status ON orders(assigned_rider_id, status);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id TEXT NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'SUPERSEDED', 'CANCELLED')),
    distance_km REAL NOT NULL,
    score REAL NOT NULL,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    is_batched INTEGER NOT NULL DEFAULT 0,
    round_number INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    responded_at REAL
);

-- Guarantees at most ONE active pending offer per order across parallel dispatch workers.
CREATE UNIQUE INDEX IF NOT EXISTS ux_dispatch_offers_one_pending_per_order
    ON dispatch_offers(order_id) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS ix_dispatch_offers_rider_status
    ON dispatch_offers(rider_id, status, expires_at);

CREATE INDEX IF NOT EXISTS ix_dispatch_offers_status_expires
    ON dispatch_offers(status, expires_at);

CREATE INDEX IF NOT EXISTS ix_dispatch_offers_order
    ON dispatch_offers(order_id, created_at);

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'DONE', 'FAILED')),
    attempt INTEGER NOT NULL DEFAULT 0,
    run_after REAL NOT NULL,
    locked_by TEXT,
    locked_at REAL,
    last_error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- Prevents duplicate queued jobs for the same order while one is pending/processing.
CREATE UNIQUE INDEX IF NOT EXISTS ux_dispatch_jobs_active_per_order
    ON dispatch_jobs(order_id) WHERE status IN ('PENDING', 'PROCESSING');

CREATE INDEX IF NOT EXISTS ix_dispatch_jobs_poll
    ON dispatch_jobs(status, run_after);

CREATE TABLE IF NOT EXISTS payment_webhook_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT,
    amount REAL,
    signature_ts INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    processed_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS order_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_order_events_order_seq ON order_events(order_id, seq);

CREATE TABLE IF NOT EXISTS surge_overrides (
    zone_key TEXT PRIMARY KEY,
    multiplier REAL NOT NULL CHECK (multiplier >= 1.0 AND multiplier <= 5.0),
    reason TEXT,
    expires_at REAL,
    updated_at REAL NOT NULL
);
"""


class Database:
    """Thread-safe SQLite WAL database with serialized IMMEDIATE transactions."""

    def __init__(self, path: str) -> None:
        self.path = path
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path,
            check_same_thread=False,
            isolation_level=None,  # explicit transaction control
            timeout=10.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            yield self._conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Execute an atomic BEGIN IMMEDIATE transaction (equivalent to row lock)."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def append_order_event(
    conn: sqlite3.Connection,
    order_id: str,
    event_type: str,
    payload: dict[str, Any],
    created_at: float | None = None,
) -> dict[str, Any]:
    ts = time.time() if created_at is None else created_at
    cur = conn.execute(
        "INSERT INTO order_events (order_id, event_type, payload_json, created_at) VALUES (?, ?, ?, ?)",
        (order_id, event_type, json.dumps(payload), ts),
    )
    return {
        "seq": int(cur.lastrowid),
        "order_id": order_id,
        "event_type": event_type,
        "payload": payload,
        "created_at": ts,
    }


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: row[k] for k in row.keys()}
