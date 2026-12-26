# Tomato Live — Architecture & Design

This document details the system architecture, data model, concurrency invariants, and engineering trade-offs for **Tomato Live**.

---

## 1. System Diagram

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider / Admin] -->|HTTPS / REST / SSE / WS| API[FastAPI App]
    PAY[Payment Provider Webhook] -->|HMAC-SHA256 Signed POST| API

    subgraph Core["Single Deployable (Modular Architecture)"]
        API --> MW["RequestID + Sliding-Window Rate Limiter + CORS + JWT RBAC"]
        MW --> SVC_O[OrderService]
        MW --> SVC_P[PaymentService]
        MW --> SVC_R[RiderService]
        MW --> SVC_S[SupportService]
        MW --> SVC_D[DispatchService]

        SVC_O -->|BEGIN IMMEDIATE TX + Outbox Job| DB[(SQLite WAL DB)]
        SVC_P -->|Idempotent Webhook Dedup| DB
        SVC_S -->|Read-Only Tool Calls| DB
        SVC_S --> GEO

        SVC_R -->|O(1) Hot Location Write| GEO["SpatialStore (Memory Grid / Redis GEO)"]
        SVC_R -->|Live Location + ETA| HUB["RealtimeHub (SSE + WS)"]
        SVC_O -->|Status Events| HUB
        SVC_D -->|Assignment Events| HUB

        subgraph Workers["Background Async Workers"]
            DW["DispatchWorker x2"]
            OS["OfferTimeoutSweeper (1s)"]
            PS["PresenceSweeper (5s / 60s TTL)"]
            LF["LocationFlusher (2s batch)"]
        end

        DW -->|Claim dispatch_jobs| DB
        DW -->|Nearest Riders + Surge| GEO
        DW -->|Create Unique Offer| DB
        OS -->|Expire 30s Offers + Re-queue| DB
        PS -->|Mark Silent Riders Offline| GEO
        PS -->|Persist Offline + Re-queue| DB
        LF -->|Write-Behind Batch Flush| DB
    end

    HUB -->|Live SSE / WebSocket| C
    SVC_S -.->|Optional LLM Synthesis| GEM[Gemini API]
```

---

## 2. Data Model

All state is persisted in SQLite (`WAL` mode, `foreign_keys = ON`, `busy_timeout = 10000ms`), accessed via serialized `BEGIN IMMEDIATE` transactions. The schema maps cleanly 1:1 to PostgreSQL + PostGIS if scaling horizontally.

### Tables & Key Constraints

| Table | Purpose | Key Invariants / Indexes |
| --- | --- | --- |
| `actors` | Users for all 4 roles (`customer`, `restaurant`, `rider`, `admin`) | `id PK`, `email UNIQUE`, `CHECK (role IN (...))` |
| `riders` | Rider capacity, live load, availability, last flushed coordinates | `id PK FK(actors)`, `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)`, `ix_riders_online_seen` |
| `orders` | Core order state machine, payment state, surge, ETA, timestamps | `id PK`, `UNIQUE(customer_id, idempotency_key)`, `status_version` optimistic counter, `ix_orders_status` |
| `dispatch_offers` | Time-bounded (30s) offers sent to riders | `id PK`, **Partial unique index** `ux_dispatch_offers_one_pending_per_order` on `(order_id) WHERE status = 'PENDING'` |
| `dispatch_jobs` | Transactional outbox queue for async dispatch | `id PK AUTOINCREMENT`, **Partial unique index** `ux_dispatch_jobs_active_per_order` on `(order_id) WHERE status IN ('PENDING','PROCESSING')` |
| `payment_webhook_events` | Webhook idempotency & audit log | `event_id PK` (prevents duplicate processing) |
| `order_events` | Append-only event timeline (SSE `Last-Event-ID` replay + AI Support) | `seq PK AUTOINCREMENT`, `ix_order_events_order_seq` |
| `surge_overrides` | Admin zone/global surge multipliers | `zone_key PK`, `CHECK (multiplier >= 1.0 AND multiplier <= 5.0)` |

### Order State Machine

```mermaid
stateDiagram-v2
    [*] --> PLACED
    PLACED --> ACCEPTED : restaurant/admin (payment_status == SUCCEEDED)
    PLACED --> CANCELLED : customer/restaurant/admin
    ACCEPTED --> READY : restaurant/admin (enqueues dispatch_job)
    ACCEPTED --> CANCELLED : customer/restaurant/admin
    READY --> PICKED_UP : assigned rider/admin
    READY --> CANCELLED : restaurant/admin (releases rider & offers)
    PICKED_UP --> DELIVERED : assigned rider/admin (releases rider, ETA=0)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

---

## 3. Concurrency & Safety Mechanisms

### Preventing Double Assignment (3-Layer Defense)
1. **No dispatch in HTTP request:** Marking an order `READY` atomically inserts a row into `dispatch_jobs` within the same transaction (transactional outbox).
2. **At most one active offer per order:** Even with multiple parallel `DispatchWorker`s, `ux_dispatch_offers_one_pending_per_order` guarantees only one `PENDING` offer can exist per order.
3. **Atomic conditional accept:** `POST /api/riders/{id}/offers/{offerId}/accept` runs inside one `BEGIN IMMEDIATE` transaction with three `rowcount == 1` checks:
   - Increment rider load: `WHERE id = ? AND active_orders_count < capacity`
   - Claim order: `WHERE id = ? AND assigned_rider_id IS NULL AND status = 'READY'`
   - Accept offer: `WHERE id = ? AND status = 'PENDING' AND expires_at > ?`
   Any failure aborts/reverts the claim cleanly and returns `409 Conflict`.

### Handling Late Acceptance (After 30s Timeout)
If a rider attempts to accept an offer after `expires_at <= now` (even before the 1s sweeper ticks), `accept_offer` commits the offer as `EXPIRED`, immediately enqueues a new `dispatch_jobs` entry for the order, wakes the dispatch worker to offer the next nearest rider, and returns `409 OFFER_EXPIRED`.

### Scaling High-Frequency Rider Location Writes (Every 5s)
- **Hot path in memory/Redis:** Every ping hits `SpatialStore` (`InMemoryGeoStore` 0.01° grid index with O(1) cell write + bounding-box radius query, or `RedisGeoStore` using `GEOADD`/`GEOSEARCH`/`ZADD` when `REDIS_URL` is configured).
- **Write-behind DB flush:** `LocationFlusher` batches dirty rider snapshots into one SQLite transaction every 2 seconds instead of writing on every ping.
- **Scoped realtime fanout:** Only customers subscribed to orders currently assigned to that rider receive location + recalculated ETA updates.
- **60s offline detection:** `PresenceSweeper` removes silent riders from the spatial index, marks `is_online = 0`, expires their pending offers, and re-enqueues affected orders.

---

## 4. Key Trade-Offs

| Decision | Trade-Off Chosen | Why |
| --- | --- | --- |
| **SQLite WAL (default single deployable)** | Simplicity & zero external DB dependency vs. multi-node write scaling | Fast serialized `BEGIN IMMEDIATE` transactions handle hundreds of concurrent orders cleanly for a single-city demo. Schema/queries port directly to Postgres + `SELECT ... FOR UPDATE`. |
| **Pluggable `SpatialStore` (Memory Grid + Redis GEO)** | In-memory grid is zero-config; Redis GEO enables shared multi-instance state | Automatically switches to `RedisGeoStore` when `REDIS_URL` is reachable without changing service code. |
| **Sequential 1-offer-at-a-time dispatch** | Slightly higher tail latency on timeouts vs. zero offer storms / contention | Prevents flooding multiple riders for one order while guaranteeing deterministic nearest-rider priority. |
| **In-process `RealtimeHub` pub/sub** | Single-instance fanout vs. external message broker | Zero latency and zero infra overhead; for multi-instance deployment, publish events through Redis Pub/Sub alongside `order_events` replay. |
| **Grounded local tool-caller fallback for AI Support** | Always deterministic & reliable vs. always calling external LLM | Uses real read-only tool calls and never invents status even without `GEMINI_API_KEY`; upgrades synthesis to Gemini automatically when a key is provided. |
| **SSE primary + WebSocket secondary** | Auto-reconnect & `Last-Event-ID` support via standard HTTP | Works smoothly behind proxies/CDNs and in curl/browsers while still offering bidirectional WS at `/ws/orders/{id}`. |
| **Route batching heuristic** | Pickup detour ≤ 1.5 km & dropoff ≤ 2.5 km (or cosine ≥ 0.45) | Simple, fast, explainable O(1) geometric batching; next step would be true TSP/road-graph routing via OSRM/Valhalla. |

---

## 5. What I Would Build Next
1. Move primary persistence to **PostgreSQL + PostGIS** with `SELECT ... FOR UPDATE SKIP LOCKED` for multi-worker horizontal dispatch scaling.
2. Back `RealtimeHub` with **Redis Pub/Sub** (or Kafka/NATS) so multiple API replicas can serve SSE/WS connections seamlessly.
3. Replace Haversine × road-factor ETA with real road-network routing (**OSRM/Valhalla**) and historical prep-time ML estimates per restaurant.
