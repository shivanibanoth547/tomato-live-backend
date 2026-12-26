from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Header, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse

from app.errors import AppError
from app.realtime import format_sse
from app.schemas import CreateOrderRequest, OrderListResponse, OrderResponse, UpdateOrderStatusRequest
from app.security import Actor, decode_access_token, extract_token, get_current_actor, get_stream_actor, require_roles

router = APIRouter(tags=["Orders & Tracking"])


@router.post("/api/orders", response_model=OrderResponse, status_code=201)
async def create_order(
    payload: CreateOrderRequest,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer", "admin")),
):
    order, replayed = await request.app.state.orders.create_order(actor, payload, idempotency_key)
    if replayed:
        response.status_code = 200
        response.headers["X-Idempotent-Replay"] = "true"
    return order


@router.get("/api/orders", response_model=OrderListResponse)
def list_orders(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    status: str | None = Query(default=None),
    actor: Actor = Depends(get_current_actor),
):
    orders = request.app.state.orders.list_orders(actor, limit=limit, status=status)
    return {"orders": orders}


@router.get("/api/orders/{order_id}", response_model=OrderResponse)
def get_order(
    order_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
):
    return request.app.state.orders.get_order(order_id, actor)


@router.post("/api/orders/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    order_id: str,
    payload: UpdateOrderStatusRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
):
    return await request.app.state.orders.transition_status(
        order_id=order_id,
        target_status_raw=payload.status,
        actor=actor,
        reason=payload.reason,
    )


@router.get("/api/orders/{order_id}/events")
def get_order_events(
    order_id: str,
    request: Request,
    since_seq: int = Query(default=0, ge=0),
    actor: Actor = Depends(get_current_actor),
):
    orders_svc = request.app.state.orders
    row = orders_svc.get_order_row(order_id)
    orders_svc.authorize_order_view(row, actor)
    return {"order_id": order_id, "events": orders_svc.get_order_events(order_id, since_seq=since_seq)}


@router.get("/api/orders/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    actor: Actor = Depends(get_stream_actor),
):
    orders_svc = request.app.state.orders
    hub = request.app.state.realtime

    row = orders_svc.get_order_row(order_id)
    orders_svc.authorize_order_view(row, actor)
    snapshot = orders_svc.serialize_order(row)

    since_seq = 0
    if last_event_id and last_event_id.isdigit():
        since_seq = int(last_event_id)

    queue = hub.subscribe_sse(order_id)

    async def event_generator():
        try:
            # 1. Immediate current-state snapshot
            yield format_sse("snapshot", snapshot, event_id=since_seq or 0)

            # 2. Replay missed persisted events on reconnect
            if since_seq > 0:
                for evt in orders_svc.get_order_events(order_id, since_seq=since_seq):
                    yield format_sse(evt["event_type"], evt["payload"], event_id=evt["seq"])

            # 3. Stream live events + keep-alive comments
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield format_sse(msg["event"], msg["data"], event_id=msg["id"])
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            hub.unsubscribe_sse(order_id, queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.websocket("/ws/orders/{order_id}")
async def track_order_ws(websocket: WebSocket, order_id: str):
    app = websocket.app
    orders_svc = app.state.orders
    hub = app.state.realtime

    auth_header = websocket.headers.get("authorization")
    token_q = websocket.query_params.get("token")
    try:
        raw_token = extract_token(auth_header, token_q)
        actor = decode_access_token(raw_token)
        row = orders_svc.get_order_row(order_id)
        orders_svc.authorize_order_view(row, actor)
    except AppError as exc:
        await websocket.close(code=4401 if exc.status_code == 401 else 4403, reason=exc.message)
        return

    await websocket.accept()
    hub.subscribe_ws(order_id, websocket)
    try:
        snapshot = orders_svc.serialize_order(row)
        await websocket.send_text(json.dumps({"id": 0, "event": "snapshot", "data": snapshot}))
        while True:
            # Keep socket alive and ignore client pings
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        hub.unsubscribe_ws(order_id, websocket)
