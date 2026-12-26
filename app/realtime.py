from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from fastapi import WebSocket


class RealtimeHub:
    """In-process pub/sub fanout hub for SSE and WebSocket order tracking."""

    def __init__(self) -> None:
        self._sse_subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._ws_subscribers: dict[str, set[WebSocket]] = {}
        self._seq_lock = asyncio.Lock()
        self._ephemeral_seq = 1_000_000
        self.events_published: int = 0

    def subscribe_sse(self, order_id: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        self._sse_subscribers.setdefault(order_id, set()).add(q)
        return q

    def unsubscribe_sse(self, order_id: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._sse_subscribers.get(order_id)
        if subs:
            subs.discard(q)
            if not subs:
                del self._sse_subscribers[order_id]

    def subscribe_ws(self, order_id: str, ws: WebSocket) -> None:
        self._ws_subscribers.setdefault(order_id, set()).add(ws)

    def unsubscribe_ws(self, order_id: str, ws: WebSocket) -> None:
        subs = self._ws_subscribers.get(order_id)
        if subs:
            subs.discard(ws)
            if not subs:
                del self._ws_subscribers[order_id]

    def _next_ephemeral_seq(self) -> int:
        self._ephemeral_seq += 1
        return self._ephemeral_seq

    async def publish(
        self,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        seq: int | None = None,
    ) -> None:
        message = {
            "id": seq if seq is not None else self._next_ephemeral_seq(),
            "event": event_type,
            "data": payload,
            "timestamp": time.time(),
        }
        self.events_published += 1

        # Fanout to SSE queues (drop oldest if a slow consumer is backed up)
        sse_subs = list(self._sse_subscribers.get(order_id, ()))
        for q in sse_subs:
            try:
                q.put_nowait(message)
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    q.put_nowait(message)
                except asyncio.QueueFull:
                    pass

        # Fanout to WebSockets
        ws_subs = list(self._ws_subscribers.get(order_id, ()))
        if ws_subs:
            raw = json.dumps(message)
            dead: list[WebSocket] = []
            for ws in ws_subs:
                try:
                    await ws.send_text(raw)
                except Exception:
                    dead.append(ws)
            for ws in dead:
                self.unsubscribe_ws(order_id, ws)

    def publish_sync(
        self,
        loop: asyncio.AbstractEventLoop | None,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        seq: int | None = None,
    ) -> None:
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(self.publish(order_id, event_type, payload, seq))
            )

    def stats(self) -> dict[str, int]:
        return {
            "sse_orders": len(self._sse_subscribers),
            "sse_clients": sum(len(s) for s in self._sse_subscribers.values()),
            "ws_orders": len(self._ws_subscribers),
            "ws_clients": sum(len(s) for s in self._ws_subscribers.values()),
            "events_published": self.events_published,
        }


def format_sse(event: str, data: dict[str, Any], event_id: int | str | None = None) -> str:
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data)}")
    return "\n".join(lines) + "\n\n"
