from __future__ import annotations

import json
import time
from typing import Any

from app.config import Settings
from app.db import Database, row_to_dict
from app.errors import AppError
from app.geo import SpatialStore, estimate_eta_seconds
from app.security import Actor


class SupportService:
    """Grounded AI Support Agent with read-only tool calls and delay classification.

    Never invents order status or ETA: every answer is built strictly from tool call outputs.
    Uses Gemini function calling when GEMINI_API_KEY is configured, with a deterministic
    grounded tool-caller fallback so automated tests work reliably offline/without keys.
    """

    def __init__(self, db: Database, spatial: SpatialStore, settings: Settings) -> None:
        self.db = db
        self.spatial = spatial
        self.settings = settings

    # ---- Read-only tools ----

    def tool_get_order(self, order_id: str) -> dict[str, Any]:
        with self.db.read() as conn:
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
        if row is None:
            return {"found": False, "order_id": order_id}
        data = row_to_dict(row)  # type: ignore[assignment]
        return {
            "found": True,
            "id": data["id"],
            "status": data["status"],
            "payment_status": data["payment_status"],
            "total": round(float(data["total"]), 2),
            "customer_id": data["customer_id"],
            "restaurant_id": data["restaurant_id"],
            "assigned_rider_id": data["assigned_rider_id"],
            "is_batched": bool(data["is_batched"]),
            "surge_multiplier": round(float(data["surge_multiplier"]), 2),
            "pickup_lat": data["pickup_lat"],
            "pickup_lng": data["pickup_lng"],
            "dropoff_lat": data["dropoff_lat"],
            "dropoff_lng": data["dropoff_lng"],
            "prep_seconds": data["prep_seconds"],
            "cancellation_reason": data["cancellation_reason"],
            "created_at": data["created_at"],
            "accepted_at": data["accepted_at"],
            "ready_at": data["ready_at"],
            "assigned_at": data["assigned_at"],
            "picked_up_at": data["picked_up_at"],
            "delivered_at": data["delivered_at"],
            "cancelled_at": data["cancelled_at"],
        }

    def tool_get_order_events(self, order_id: str) -> dict[str, Any]:
        with self.db.read() as conn:
            rows = conn.execute(
                "SELECT seq, event_type, payload_json, created_at FROM order_events WHERE order_id = ? ORDER BY seq ASC",
                (order_id,),
            ).fetchall()
            offer_stats = conn.execute(
                """
                SELECT status, COUNT(*) AS cnt FROM dispatch_offers
                WHERE order_id = ?
                GROUP BY status
                """,
                (order_id,),
            ).fetchall()
        return {
            "event_count": len(rows),
            "offer_counts": {r["status"]: int(r["cnt"]) for r in offer_stats},
            "recent_events": [
                {
                    "seq": int(r["seq"]),
                    "event_type": r["event_type"],
                    "payload": json.loads(r["payload_json"]),
                    "created_at": r["created_at"],
                }
                for r in rows[-10:]
            ],
        }

    def tool_get_rider_and_eta(self, order_data: dict[str, Any], now: float | None = None) -> dict[str, Any]:
        if not order_data.get("found"):
            return {"rider_assigned": False, "eta_seconds": None, "eta_minutes": None}

        ts = time.time() if now is None else now
        rider_id = order_data.get("assigned_rider_id")
        rider_lat = None
        rider_lng = None
        rider_speed = None
        rider_online = False

        if rider_id:
            loc = self.spatial.get(rider_id)
            if loc is not None:
                rider_lat = loc.lat
                rider_lng = loc.lng
                rider_speed = loc.speed_kmh
                rider_online = (ts - loc.last_seen_at) <= self.settings.rider_offline_seconds
            else:
                with self.db.read() as conn:
                    rrow = conn.execute(
                        "SELECT last_lat, last_lng, speed_kmh, last_seen_at, is_online FROM riders WHERE id = ?",
                        (rider_id,),
                    ).fetchone()
                if rrow:
                    rider_lat = rrow["last_lat"]
                    rider_lng = rrow["last_lng"]
                    rider_speed = rrow["speed_kmh"]
                    rider_online = bool(rrow["is_online"]) and bool(rrow["last_seen_at"]) and (
                        ts - rrow["last_seen_at"]
                    ) <= self.settings.rider_offline_seconds

        eta_s = estimate_eta_seconds(
            status=order_data["status"],
            pickup_lat=order_data["pickup_lat"],
            pickup_lng=order_data["pickup_lng"],
            dropoff_lat=order_data["dropoff_lat"],
            dropoff_lng=order_data["dropoff_lng"],
            rider_lat=rider_lat,
            rider_lng=rider_lng,
            rider_speed_kmh=rider_speed,
            prep_seconds=order_data["prep_seconds"],
            accepted_at=order_data.get("accepted_at"),
            surge_multiplier=order_data.get("surge_multiplier", 1.0),
            default_city_speed_kmh=self.settings.default_city_speed_kmh,
            road_distance_factor=self.settings.road_distance_factor,
            pickup_dwell_seconds=self.settings.pickup_dwell_seconds,
            now=ts,
        )
        return {
            "rider_assigned": bool(rider_id),
            "rider_id": rider_id,
            "rider_online": rider_online,
            "rider_location": {"lat": rider_lat, "lng": rider_lng} if rider_lat is not None else None,
            "eta_seconds": eta_s,
            "eta_minutes": round(eta_s / 60.0, 1) if eta_s is not None else None,
        }

    def tool_classify_delay(
        self,
        order_data: dict[str, Any],
        events_data: dict[str, Any],
        rider_data: dict[str, Any],
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else now
        if not order_data.get("found"):
            return {
                "is_late": False,
                "code": "ORDER_NOT_FOUND",
                "severity": "NONE",
                "reason": "Order does not exist in the system.",
                "recommended_action": "Ask the customer to verify their order ID.",
            }

        status = order_data["status"]
        payment_status = order_data["payment_status"]
        offer_counts = events_data.get("offer_counts", {})
        expired_or_rejected = offer_counts.get("EXPIRED", 0) + offer_counts.get("REJECTED", 0)

        if status == "CANCELLED":
            return {
                "is_late": False,
                "code": "CANCELLED",
                "severity": "NONE",
                "reason": order_data.get("cancellation_reason") or "Order was cancelled.",
                "recommended_action": "Confirm refund status if payment succeeded.",
            }

        if status == "DELIVERED":
            total_s = (order_data.get("delivered_at") or ts) - order_data["created_at"]
            was_late = total_s > self.settings.delivery_delay_sla_seconds
            return {
                "is_late": was_late,
                "code": "DELIVERED_LATE" if was_late else "ON_TIME",
                "severity": "LOW" if was_late else "NONE",
                "reason": (
                    f"Order was delivered in {round(total_s / 60.0, 1)} minutes "
                    f"({'exceeding' if was_late else 'within'} {self.settings.delivery_delay_sla_seconds // 60}m SLA)."
                ),
                "recommended_action": "Offer apology credit if late." if was_late else "No action needed.",
            }

        if status == "PLACED" and payment_status != "SUCCEEDED":
            return {
                "is_late": False,
                "code": "PAYMENT_PENDING" if payment_status == "PENDING" else "PAYMENT_FAILED",
                "severity": "LOW",
                "reason": f"Order is waiting for payment confirmation (payment_status={payment_status}).",
                "recommended_action": "Ask customer to complete payment so the restaurant can accept.",
            }

        if status == "ACCEPTED" and order_data.get("accepted_at"):
            prep_elapsed = ts - order_data["accepted_at"]
            if prep_elapsed > self.settings.kitchen_delay_sla_seconds:
                return {
                    "is_late": True,
                    "code": "KITCHEN_DELAY",
                    "severity": "HIGH" if prep_elapsed > self.settings.kitchen_delay_sla_seconds * 1.5 else "MEDIUM",
                    "reason": f"Restaurant has been preparing this order for {round(prep_elapsed / 60.0, 1)} minutes.",
                    "recommended_action": "Ping restaurant kitchen for revised READY time.",
                }

        if status == "READY" and not order_data.get("assigned_rider_id"):
            wait_s = ts - (order_data.get("ready_at") or order_data["created_at"])
            if expired_or_rejected >= 2:
                return {
                    "is_late": True,
                    "code": "OFFER_TIMEOUT_CHURN",
                    "severity": "HIGH",
                    "reason": f"{expired_or_rejected} rider offers expired or were rejected while waiting {round(wait_s / 60.0, 1)} minutes.",
                    "recommended_action": "Increase zone surge incentive or expand dispatch radius.",
                }
            if wait_s > self.settings.dispatch_delay_sla_seconds:
                return {
                    "is_late": True,
                    "code": "NO_RIDER_AVAILABLE",
                    "severity": "HIGH",
                    "reason": f"Order has been READY for {round(wait_s / 60.0, 1)} minutes with no rider assigned yet.",
                    "recommended_action": "Escalate to ops to manually assign or boost surge.",
                }

        if status == "PICKED_UP" and order_data.get("picked_up_at"):
            transit_s = ts - order_data["picked_up_at"]
            if rider_data.get("rider_assigned") and not rider_data.get("rider_online"):
                return {
                    "is_late": True,
                    "code": "RIDER_OFFLINE",
                    "severity": "HIGH",
                    "reason": "Assigned rider has not sent a location update in over 60 seconds.",
                    "recommended_action": "Contact rider via ops hotline and monitor order.",
                }
            if transit_s > self.settings.delivery_delay_sla_seconds * 0.6:
                return {
                    "is_late": True,
                    "code": "TRAFFIC_OR_SLOW_PROGRESS",
                    "severity": "MEDIUM",
                    "reason": f"Order has been in transit for {round(transit_s / 60.0, 1)} minutes.",
                    "recommended_action": "Share updated live ETA with customer and monitor route.",
                }

        return {
            "is_late": False,
            "code": "ON_TIME",
            "severity": "NONE",
            "reason": f"Order is progressing normally in status '{status}'.",
            "recommended_action": "No intervention required.",
        }

    def _compose_grounded_answer(
        self,
        question: str,
        order_data: dict[str, Any],
        rider_data: dict[str, Any],
        delay: dict[str, Any],
    ) -> str:
        if not order_data.get("found"):
            return f"I could not find an order with ID '{order_data['order_id']}' in our system."

        q = question.lower()
        status = order_data["status"]
        eta_min = rider_data.get("eta_minutes")
        rider_id = rider_data.get("rider_id")
        payment = order_data["payment_status"]

        parts = [f"Order {order_data['id']} is currently {status} (payment: {payment})."]

        if status == "DELIVERED":
            parts.append("Your order has already been delivered.")
        elif status == "CANCELLED":
            reason = order_data.get("cancellation_reason")
            parts.append(f"It was cancelled{f' ({reason})' if reason else ''}.")
        elif rider_id:
            online_txt = "online" if rider_data.get("rider_online") else "temporarily offline"
            parts.append(f"Rider {rider_id} ({online_txt}) is assigned.")
            if eta_min is not None:
                parts.append(f"Current estimated arrival is about {eta_min} minutes.")
        elif status == "READY":
            parts.append("Your food is ready and we are finding the nearest available rider.")
            if eta_min is not None:
                parts.append(f"Current estimated arrival is about {eta_min} minutes.")
        elif eta_min is not None:
            parts.append(f"Estimated arrival is about {eta_min} minutes.")

        if any(k in q for k in ("late", "delay", "slow", "why", "taking long", "stuck")) or delay["is_late"]:
            parts.append(f"Delay check: {delay['code']} — {delay['reason']}")

        return " ".join(parts)

    def _try_gemini_synthesis(
        self,
        question: str,
        order_data: dict[str, Any],
        events_data: dict[str, Any],
        rider_data: dict[str, Any],
        delay: dict[str, Any],
    ) -> str | None:
        if not self.settings.gemini_api_key:
            return None
        try:
            from google import genai  # type: ignore[import-not-found]

            client = genai.Client(api_key=self.settings.gemini_api_key)
            facts = {
                "order": order_data,
                "events": events_data,
                "rider_and_eta": rider_data,
                "delay_classification": delay,
            }
            prompt = (
                "You are Tomato Live customer support. Answer the customer's question strictly "
                "from the tool output JSON below. NEVER invent a status, rider, or ETA not present "
                "in the JSON. Be concise (1-3 sentences).\n\n"
                f"Question: {question}\n\n"
                f"Tool Outputs JSON:\n{json.dumps(facts, default=str)}"
            )
            resp = client.models.generate_content(
                model=self.settings.gemini_model,
                contents=prompt,
            )
            text = getattr(resp, "text", None)
            if text and text.strip():
                return text.strip()
        except Exception:
            return None
        return None

    async def ask(self, order_id: str, question: str, actor: Actor) -> dict[str, Any]:
        # Step 1: Execute grounded read-only tool calls
        order_data = self.tool_get_order(order_id)
        tool_calls = [
            {
                "tool": "get_order",
                "args": {"order_id": order_id},
                "summary": (
                    f"status={order_data['status']}, payment={order_data['payment_status']}"
                    if order_data.get("found")
                    else "order_not_found"
                ),
            }
        ]

        if not order_data.get("found"):
            delay = self.tool_classify_delay(order_data, {}, {})
            raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found", {"delay_classification": delay})

        # Enforce RBAC so customers cannot snoop other customers' orders
        if actor.role == "customer" and order_data["customer_id"] != actor.id:
            raise AppError(403, "FORBIDDEN", "You can only ask support about your own orders")
        if actor.role == "restaurant" and order_data["restaurant_id"] != actor.id:
            raise AppError(403, "FORBIDDEN", "You can only ask support about your restaurant's orders")
        if actor.role == "rider" and order_data.get("assigned_rider_id") != actor.id:
            raise AppError(403, "FORBIDDEN", "You can only ask support about orders assigned to you")

        events_data = self.tool_get_order_events(order_id)
        tool_calls.append(
            {
                "tool": "get_order_events",
                "args": {"order_id": order_id},
                "summary": f"{events_data['event_count']} events, offers={events_data['offer_counts']}",
            }
        )

        rider_data = self.tool_get_rider_and_eta(order_data)
        tool_calls.append(
            {
                "tool": "get_rider_and_eta",
                "args": {"order_id": order_id},
                "summary": (
                    f"rider={rider_data['rider_id']}, online={rider_data['rider_online']}, eta_min={rider_data['eta_minutes']}"
                ),
            }
        )

        delay = self.tool_classify_delay(order_data, events_data, rider_data)
        tool_calls.append(
            {
                "tool": "classify_delay",
                "args": {"order_id": order_id},
                "summary": f"code={delay['code']}, is_late={delay['is_late']}, severity={delay['severity']}",
            }
        )

        gemini_answer = self._try_gemini_synthesis(question, order_data, events_data, rider_data, delay)
        if gemini_answer:
            answer = gemini_answer
            provider = "gemini"
        else:
            answer = self._compose_grounded_answer(question, order_data, rider_data, delay)
            provider = "local-tool-agent"

        return {
            "order_id": order_id,
            "answer": answer,
            "status": order_data["status"],
            "payment_status": order_data["payment_status"],
            "eta_seconds": rider_data["eta_seconds"],
            "eta_minutes": rider_data["eta_minutes"],
            "delay_classification": delay,
            "tool_calls": tool_calls,
            "grounded": True,
            "provider": provider,
        }

    def list_ops_delays(self, limit: int = 100) -> dict[str, Any]:
        now = time.time()
        with self.db.read() as conn:
            rows = conn.execute(
                """
                SELECT id FROM orders
                WHERE status NOT IN ('DELIVERED', 'CANCELLED')
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (max(1, min(limit, 500)),),
            ).fetchall()

        summary: dict[str, int] = {}
        delayed_orders: list[dict[str, Any]] = []
        for r in rows:
            oid = r["id"]
            order_data = self.tool_get_order(oid)
            events_data = self.tool_get_order_events(oid)
            rider_data = self.tool_get_rider_and_eta(order_data, now=now)
            delay = self.tool_classify_delay(order_data, events_data, rider_data, now=now)
            code = delay["code"]
            summary[code] = summary.get(code, 0) + 1
            if delay["is_late"]:
                delayed_orders.append(
                    {
                        "order_id": oid,
                        "status": order_data["status"],
                        "rider_id": order_data["assigned_rider_id"],
                        "delay": delay,
                    }
                )

        return {
            "total_active_checked": len(rows),
            "delayed_count": len(delayed_orders),
            "by_reason": summary,
            "delayed_orders": delayed_orders,
            "generated_at": now,
        }
