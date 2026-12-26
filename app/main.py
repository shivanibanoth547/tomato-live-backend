from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.base import BaseHTTPMiddleware

from app.config import Settings, get_settings
from app.db import Database
from app.errors import register_exception_handlers
from app.geo import create_spatial_store
from app.ratelimit import RateLimitMiddleware, SlidingWindowRateLimiter
from app.realtime import RealtimeHub
from app.routes import auth, eval_hooks, ops, orders, payments, riders, support
from app.services.dispatch import DispatchService
from app.services.eval_hooks import EvalHookService
from app.services.orders import OrderService
from app.services.payments import PaymentService
from app.services.riders import RiderService
from app.services.support import SupportService
from app.surge import SurgeEngine

logger = logging.getLogger("tomato_live")


class RequestIDMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        req_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex[:16]
        request.state.request_id = req_id
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        response.headers["X-Request-ID"] = req_id
        response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.2f}"
        return response


async def _dispatch_worker_loop(
    app: FastAPI,
    worker_id: str,
    stop_event: asyncio.Event,
) -> None:
    dispatch_event: asyncio.Event = app.state.dispatch_event
    dispatch_svc: DispatchService = app.state.dispatch
    poll_interval: float = app.state.settings.dispatch_poll_interval_seconds

    while not stop_event.is_set():
        try:
            did_work = await dispatch_svc.process_one_job(worker_id=worker_id)
            if did_work:
                # Drain immediately while queue has pending jobs
                continue
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Dispatch worker %s error", worker_id)

        dispatch_event.clear()
        try:
            await asyncio.wait_for(dispatch_event.wait(), timeout=poll_interval)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            break


async def _offer_sweeper_loop(app: FastAPI, stop_event: asyncio.Event) -> None:
    dispatch_svc: DispatchService = app.state.dispatch
    interval: float = app.state.settings.offer_sweep_interval_seconds
    while not stop_event.is_set():
        try:
            await dispatch_svc.sweep_expired_offers()
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Offer sweeper error")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            break


async def _location_flusher_loop(app: FastAPI, stop_event: asyncio.Event) -> None:
    riders_svc: RiderService = app.state.riders
    interval: float = app.state.settings.location_flush_interval_seconds
    while not stop_event.is_set():
        try:
            riders_svc.flush_dirty_locations()
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Location flusher error")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            break


async def _presence_sweeper_loop(app: FastAPI, stop_event: asyncio.Event) -> None:
    riders_svc: RiderService = app.state.riders
    interval: float = app.state.settings.presence_sweep_interval_seconds
    while not stop_event.is_set():
        try:
            await riders_svc.sweep_offline_riders()
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Presence sweeper error")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        except asyncio.CancelledError:
            break


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Reset dispatch_event bound to the running event loop
        stop_event = asyncio.Event()
        tasks: list[asyncio.Task] = []

        if cfg.enable_background_workers:
            for idx in range(max(1, cfg.dispatch_worker_count)):
                tasks.append(
                    asyncio.create_task(_dispatch_worker_loop(app, f"dispatch-{idx + 1}", stop_event))
                )
            tasks.append(asyncio.create_task(_offer_sweeper_loop(app, stop_event)))
            tasks.append(asyncio.create_task(_location_flusher_loop(app, stop_event)))
            tasks.append(asyncio.create_task(_presence_sweeper_loop(app, stop_event)))

        try:
            yield
        finally:
            stop_event.set()
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            app.state.riders.flush_dirty_locations()
            app.state.db.close()

    app = FastAPI(
        title=cfg.app_name,
        version="1.0.0",
        description=(
            "High-concurrency food delivery order dispatch & live tracking backend.\n\n"
            "- **Auth & RBAC**: JWT (`customer`, `restaurant`, `rider`, `admin`)\n"
            "- **State Machine & Idempotency**: Strict transitions + `Idempotency-Key`\n"
            "- **Async Dispatch Queue**: Transactional outbox + parallel-safe atomic claims\n"
            "- **Location Store**: Grid spatial index (or Redis GEO) + 60s offline detection\n"
            "- **Realtime Tracking**: SSE (`GET /api/orders/{id}/track`) & WebSocket (`/ws/orders/{id}`)\n"
            "- **Signed Payment Webhooks**: HMAC-SHA256 verification + replay protection + idempotency\n"
            "- **AI Support**: Grounded tool-calling answers & delay classification\n"
            "- **Bonuses**: Route batching (2 orders), surge-aware dispatch, sliding-window rate limiting"
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    # Wire core infrastructure & services
    db = Database(cfg.database_path)
    spatial, spatial_backend = create_spatial_store(cfg.redis_url)
    realtime = RealtimeHub()
    dispatch_event = asyncio.Event()
    surge = SurgeEngine(db, spatial, cfg.rider_offline_seconds)

    app.state.settings = cfg
    app.state.db = db
    app.state.spatial = spatial
    app.state.spatial_backend = spatial_backend
    app.state.realtime = realtime
    app.state.dispatch_event = dispatch_event
    app.state.surge = surge
    app.state.limiter = SlidingWindowRateLimiter()

    app.state.orders = OrderService(db, spatial, realtime, surge, cfg, dispatch_event)
    app.state.payments = PaymentService(db, realtime, cfg)
    app.state.riders = RiderService(db, spatial, realtime, cfg, dispatch_event)
    app.state.dispatch = DispatchService(db, spatial, realtime, surge, cfg, dispatch_event)
    app.state.support = SupportService(db, spatial, cfg)
    app.state.eval_hooks = EvalHookService(db, spatial)

    # Middleware (outermost runs first)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(RateLimitMiddleware, limiter=app.state.limiter, settings=cfg)
    app.add_middleware(RequestIDMiddleware)

    register_exception_handlers(app)

    # Routes
    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(ops.router)
    app.include_router(eval_hooks.router)

    @app.get("/", tags=["Health"])
    def root():
        return {
            "service": cfg.app_name,
            "status": "ok",
            "docs": "/docs",
            "health": "/health",
            "spatial_backend": app.state.spatial_backend,
            "eval_hooks_enabled": cfg.enable_eval_hooks,
        }

    @app.get("/health", tags=["Health"])
    def health():
        with db.read() as conn:
            conn.execute("SELECT 1").fetchone()
        return {
            "status": "healthy",
            "spatial_backend": app.state.spatial_backend,
            "online_riders": spatial.count_online(cfg.rider_offline_seconds),
            "timestamp": time.time(),
        }

    return app


app = create_app()
