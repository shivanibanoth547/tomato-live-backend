# Tomato Live — Order Dispatch & Live Tracking Backend

A production-ready, single-deployable backend for **Tomato Live** (50,000 orders/day in one city): high-concurrency order API, transactional-outbox async dispatch worker, hot geospatial location store, realtime SSE & WebSocket tracking with live ETA, HMAC-signed payment webhooks, grounded AI support with tool calls, and bonus features (route batching, surge-aware assignment, sliding-window rate limiting).

---

## Architecture Overview

```text
                    ┌──────────────────────────────────────┐
   HTTP / SSE / WS  │           FastAPI Application        │
  ─────────────────►│  RequestID • RateLimiter • CORS      │
                    │  JWT RBAC • Consistent Error Format  │
                    └──────┬───────────────┬───────────────┘
                           │               │
        ┌──────────────────▼───┐       ┌───▼───────────────────┐
        │   Order / Payment    │       │   RealtimeHub (pub/sub│
        │   Support / Auth     │       │   SSE + WebSocket +   │
        │   Eval Hooks         │       │   Last-Event-ID replay│
        └──────┬──────────┬────┘       └───────────▲───────────┘
               │          │                        │
               │ (same TX)│ outbox job             │ live location + ETA
               ▼          ▼                        │
    ┌─────────────────┐  ┌─────────────────────────────────────┐
    │   SQLite (WAL)  │  │       Hot SpatialStore              │
    │   BEGIN IMMED.  │  │   InMemoryGeoStore (grid O(1)) OR   │
    │   Partial Uniq  │  │   RedisGeoStore (GEOADD/GEOSEARCH)  │
    │   Idempotency   │  └─────────────────▲───────────────────┘
    └────────▲────────┘                    │ 5s pings
             │                             │
    ┌────────┴─────────────────────────────┴───────────────────┐
    │                  Background Async Workers                │
    │  • DispatchWorker (x2): consumes dispatch_jobs outbox    │
    │  • OfferTimeoutSweeper: expires 30s offers & re-queues   │
    │  • PresenceSweeper: 60s silent riders → offline          │
    │  • LocationFlusher: write-behind batch flush every 2s    │
    └──────────────────────────────────────────────────────────┘
```

### Core Guarantees
- **Zero double assignment:** enforced at 3 layers:
  1. **Single live offer per order:** SQL partial unique index `ux_dispatch_offers_one_pending_per_order` on `dispatch_offers(order_id) WHERE status = 'PENDING'`.
  2. **Transactional outbox:** `READY` transition writes a `dispatch_jobs` row in the same `BEGIN IMMEDIATE` transaction (never dispatches inside the HTTP request).
  3. **Atomic conditional claim on accept:** three `rowcount == 1` conditional `UPDATE`s inside a single `BEGIN IMMEDIATE` transaction:
     - `UPDATE riders SET active_orders_count = active_orders_count + 1 WHERE id = ? AND active_orders_count < capacity`
     - `UPDATE orders SET assigned_rider_id = ? WHERE id = ? AND assigned_rider_id IS NULL AND status = 'READY'`
     - `UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = ? AND status = 'PENDING' AND expires_at > ?`
- **Zero rider over-booking:** DB `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)` plus atomic accept guard.
- **No duplicate orders:** `UNIQUE(customer_id, idempotency_key)` with SHA-256 request payload fingerprint (`200` replay for identical body, `409 IDEMPOTENCY_KEY_CONFLICT` for mismatched body).
- **Tamper- & replay-proof payments:** HMAC-SHA256 verification over `"<t>.<raw_body>"` with `hmac.compare_digest`, timestamp replay tolerance (`300s`), and idempotent dedup via `payment_webhook_events(event_id PRIMARY KEY)`.

---

## Walkthrough Q&A

**1. How do you prevent double assignment under parallel dispatch?**  
Dispatch never happens inside the HTTP request handler — setting an order to `READY` writes a unique job row to `dispatch_jobs` inside the same transaction. Multiple `DispatchWorker`s race safely because `dispatch_jobs` claims are conditional (`UPDATE ... WHERE status = 'PENDING'`) and `dispatch_offers` has a partial unique index allowing at most one `PENDING` offer per order. On accept, `accept_offer` runs a single `BEGIN IMMEDIATE` transaction that atomically increments rider load (`WHERE active_orders_count < capacity`), claims the order (`WHERE assigned_rider_id IS NULL AND status = 'READY'`), and marks the offer `ACCEPTED`, superseding any other offer.

**2. What happens when a rider accepts after the 30-second timeout?**  
Even if the 1-second `OfferTimeoutSweeper` has not yet run, `accept_offer` checks `offer.expires_at <= now` inside the transaction. It commits the offer as `EXPIRED`, immediately enqueues a new `dispatch_jobs` entry for the order, wakes the dispatch worker so the next nearest rider receives the offer, and returns `409 Conflict` with error code `OFFER_EXPIRED`.

**3. How do rider location writes scale (pings every 5 seconds)?**  
50,000 orders/day with ~200–1,000 active riders pinging every 5s is ~40–200 writes/sec. Hot pings go straight into `SpatialStore` (`InMemoryGeoStore` grid cells with O(1) writes & bounding-cell radius lookup, or `RedisGeoStore` via `GEOADD`/`GEOSEARCH`/`ZADD` when `REDIS_URL` is configured). Disk writes are decoupled via a write-behind `LocationFlusher` that batches dirty rider snapshots into one SQLite transaction every 2 seconds. Live SSE/WebSocket fanout updates only customers tracking that rider's active order(s).

---

## Quick Start (Local)

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r requirements.txt
cp .env.example .env

uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

- OpenAPI / Swagger UI: `http://localhost:8000/docs`
- Health check: `http://localhost:8000/health`

---

## Environment Variables

| Variable | Default | Notes |
| --- | --- | --- |
| `ENABLE_EVAL_HOOKS` | `false` | Set `true` on evaluation deployments to enable `POST /api/eval/actors` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Secret for HMAC-SHA256 `X-Signature` verification |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | Max clock drift / replay window for webhooks |
| `JWT_SECRET` | dev secret | Replace with a strong 32+ char secret in production |
| `DATABASE_PATH` | `./tomato_live.db` | SQLite WAL database path |
| `REDIS_URL` | `""` | Optional; activates `RedisGeoStore` when reachable |
| `RIDER_OFFLINE_SECONDS` | `60` | Riders silent longer than this go offline |
| `OFFER_TTL_SECONDS` | `30` | Dispatch offer acceptance window |
| `BATCHING_ENABLED` | `true` | Bonus: batch 2 route-aligned orders per rider |
| `RATE_LIMIT_ENABLED` | `true` | Bonus: sliding-window rate limiter |
| `GEMINI_API_KEY` | `""` | Optional; uses deterministic grounded tool-caller when unset |

---

## API Contract & Test Hooks

### Auth & Roles (`M1`)
- `POST /api/auth/register` — register `customer`, `restaurant`, `rider`, or `admin`
- `POST /api/auth/login` — obtain JWT bearer token
- `GET /api/auth/me` — inspect current actor

### Orders & Tracking (`M2`, `M5`)
- `POST /api/orders` — requires `Idempotency-Key` header; returns `id`, `status`, `total` (+ full order)
- `GET /api/orders` — list orders scoped by caller role
- `GET /api/orders/{id}` — order details + live rider location + ETA
- `POST /api/orders/{id}/status` — strict transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus cancellation rules)
- `GET /api/orders/{id}/events` — persisted order event timeline
- `GET /api/orders/{id}/track` — **SSE** realtime stream (`Authorization: Bearer <token>` or `?token=<jwt>`, supports `Last-Event-ID` replay)
- `WS /ws/orders/{id}` — **WebSocket** realtime stream (`?token=<jwt>` or `Authorization` header)

### Riders & Dispatch (`M3`, `M4`)
- `POST /api/riders/{id}/location` — ingest rider location ping (5s cadence) & push live ETA
- `PATCH /api/riders/{id}/availability` — toggle rider availability
- `GET /api/riders/{id}/offers` — returns `{"offers": [{"offer_id", "order_id", ...}]}`
- `POST /api/riders/{id}/offers/{offerId}/accept` — atomic claim under concurrency
- `POST /api/riders/{id}/offers/{offerId}/reject` — reject & immediately re-dispatch
- `GET /api/riders/nearby?lat=&lng=&radius_km=` — radius lookup (admin/restaurant)

### Payments (`M6`)
- `POST /api/payments/webhook` — header `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, body `{"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}`

### AI Support (`M7`)
- `POST /api/support/ask` — grounded answers from read-only tool calls (`get_order`, `get_order_events`, `get_rider_and_eta`, `classify_delay`) + structured ops `delay_classification`

### Ops & Bonuses
- `GET /api/ops/stats` — live dispatch queue, location pings, invariance checks (`double_assigned_orders`, `riders_over_capacity`)
- `GET /api/ops/delays` — aggregated delay reasons across active orders
- `GET /api/ops/surge` — live surge multipliers by zone
- `POST /api/admin/surge` — admin surge override

### Evaluation Hook
- `POST /api/eval/actors` — enabled when `ENABLE_EVAL_HOOKS=true`

```json
{
  "riders": 5,
  "restaurants": 2,
  "customers": 3,
  "near": {"lat": 12.9716, "lng": 77.5946},
  "rider_capacity": 2
}
```

### Consistent Error Format
```json
{
  "error": {
    "code": "ILLEGAL_STATE_TRANSITION",
    "message": "Cannot transition order from 'PLACED' to 'READY'",
    "details": {"current_status": "PLACED", "target_status": "READY", "allowed_next": ["ACCEPTED", "CANCELLED"]},
    "request_id": "a1b2c3d4e5f67890"
  }
}
```

---

## Testing & Simulator

Run the full test suite (auth, state machine, idempotency, webhooks, dispatch races, offline sweep, SSE/ETA, AI support, surge, rate limiting):
```bash
pytest -v
```

Run the load & concurrency simulator (`G2`):
```bash
python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 200
```

---

## Docker Deployment

```bash
docker compose up --build -d
```

For single-container deployment (e.g. Render / Railway / Fly.io), deploy using the included `Dockerfile` and set:
- `ENABLE_EVAL_HOOKS=true`
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- `JWT_SECRET=<strong-random-secret>`

---

## Feature Status

| Requirement | Status | Implementation Notes |
| --- | --- | --- |
| `M1` Auth, RBAC, validation, consistent errors | Done | JWT HS256 (`customer`, `restaurant`, `rider`, `admin`), Pydantic validation, standard `{error: {code, message, details, request_id}}` |
| `M2` Order state machine & idempotency | Done | Strict transitions + cancellation rules, `Idempotency-Key` SHA-256 fingerprint replay/conflict |
| `M3` Rider locations & 60s offline detection | Done | `InMemoryGeoStore` (grid O(1)) + optional `RedisGeoStore`, write-behind flusher, 60s offline sweep + offer requeue |
| `M4` Async dispatch, 30s timeout, race safety | Done | Transactional outbox (`dispatch_jobs`), partial unique index, atomic `BEGIN IMMEDIATE` accept, reject/timeout re-dispatch |
| `M5` Realtime tracking & live ETA | Done | SSE (`GET /api/orders/{id}/track` with `Last-Event-ID`), WebSocket (`WS /ws/orders/{id}`), live recalculated ETA |
| `M6` Signed payment webhook | Done | HMAC-SHA256 verification on raw body, 300s replay tolerance, `event_id` idempotency, blocks `ACCEPTED` before payment |
| `M7` Grounded AI support & delay classifier | Done | `POST /api/support/ask` with 4 read-only tool calls, optional Gemini synthesis + deterministic fallback, `GET /api/ops/delays` |
| `G1` Integration tests for dispatch races | Done | 16 pytest tests (`pytest -v`) including parallel worker & accept races |
| `G2` Load simulator (100 riders, 200+ orders) | Done | `scripts/simulate.py` — verified 200/200 assigned, 1,283 pings, **0 double assignments** |
| Bonus: 2-order route batching | Done | Detour + direction-cosine compatibility check for riders with `capacity >= 2` |
| Bonus: Surge-aware assignment | Done | Zone demand/supply multiplier + `GET /api/ops/surge` + `POST /api/admin/surge` |
| Bonus: Rate limiting | Done | Sliding-window middleware returning `429 RATE_LIMITED` + `X-RateLimit-*` headers |

---

## Test Logins & Actor Setup

For automated tests and quick demos, no hardcoded passwords are needed — use either:
1. **Eval hook** (when `ENABLE_EVAL_HOOKS=true`):
   `POST /api/eval/actors` returns ready-to-use JWT tokens for `riders`, `restaurants`, and `customers`.
2. **Self-registration**:
   `POST /api/auth/register` with `role` set to `"customer"`, `"restaurant"`, `"rider"`, or `"admin"`, followed by `POST /api/auth/login`.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the full system diagram, data model, and design trade-offs.

---

## AI Usage Log

- **Tools used:** Antigravity (Gemini coding assistant).
- **What AI helped with:** Scaffolding FastAPI modules, SQLite WAL schema and partial unique indexes, Pydantic schemas, pytest integration tests, `scripts/simulate.py`, and drafting `README.md` / `ARCHITECTURE.md`.
- **Verification performed:** Executed full `pytest -v` test suite (16/16 passing), ran live `scripts/simulate.py` load test (100 moving riders, 200 orders, 0 double assignments), and manually verified webhook replay protection, state machine guards, RBAC, and grounded AI support responses against a running server.

