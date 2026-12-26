from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from app.config import Settings
from app.db import Database, append_order_event
from app.errors import AppError
from app.realtime import RealtimeHub
from app.schemas import PaymentWebhookPayload
from app.security import verify_webhook_signature


class PaymentService:
    def __init__(self, db: Database, realtime: RealtimeHub, settings: Settings) -> None:
        self.db = db
        self.realtime = realtime
        self.settings = settings

    async def handle_webhook(self, raw_body: bytes, signature_header: str | None) -> dict[str, Any]:
        # 1. Verify HMAC-SHA256 signature & replay tolerance on EXACT raw body
        sig_ts = verify_webhook_signature(
            header_value=signature_header,
            raw_body=raw_body,
            secret=self.settings.payment_webhook_secret,
            tolerance_seconds=self.settings.webhook_tolerance_seconds,
        )

        # 2. Parse & validate JSON payload
        try:
            data = json.loads(raw_body.decode("utf-8"))
        except Exception:
            raise AppError(400, "INVALID_JSON", "Webhook body must be valid JSON")

        try:
            payload = PaymentWebhookPayload.model_validate(data)
        except Exception as exc:
            raise AppError(422, "VALIDATION_ERROR", "Webhook payload validation failed", {"detail": str(exc)})

        event_id = payload.id
        event_type = payload.type
        order_id = payload.data.order_id
        amount = payload.data.amount
        now = time.time()
        realtime_event: dict[str, Any] | None = None

        # 3. Atomic idempotent webhook processing
        try:
            with self.db.transaction() as conn:
                existing = conn.execute(
                    "SELECT event_id, event_type, order_id FROM payment_webhook_events WHERE event_id = ?",
                    (event_id,),
                ).fetchone()
                if existing is not None:
                    return {
                        "ok": True,
                        "duplicate": True,
                        "event_id": event_id,
                        "order_id": existing["order_id"],
                        "type": existing["event_type"],
                    }

                order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                if order is None:
                    raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' referenced in webhook not found")

                if amount is not None and abs(float(amount) - float(order["total"])) > 0.01:
                    raise AppError(
                        422,
                        "AMOUNT_MISMATCH",
                        "Payment amount does not match order total",
                        {"expected": round(float(order["total"]), 2), "received": round(float(amount), 2)},
                    )

                conn.execute(
                    """
                    INSERT INTO payment_webhook_events (event_id, event_type, order_id, amount, signature_ts, payload_json, processed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (event_id, event_type, order_id, amount, sig_ts, raw_body.decode("utf-8"), now),
                )

                new_payment_status = order["payment_status"]
                if event_type == "payment.succeeded":
                    new_payment_status = "SUCCEEDED"
                    conn.execute(
                        "UPDATE orders SET payment_status = 'SUCCEEDED', paid_at = COALESCE(paid_at, ?), updated_at = ? WHERE id = ?",
                        (now, now, order_id),
                    )
                elif event_type == "payment.failed":
                    if order["payment_status"] != "SUCCEEDED":
                        new_payment_status = "FAILED"
                        conn.execute(
                            "UPDATE orders SET payment_status = 'FAILED', updated_at = ? WHERE id = ?",
                            (now, order_id),
                        )

                realtime_event = append_order_event(
                    conn,
                    order_id,
                    "payment",
                    {
                        "order_id": order_id,
                        "event_id": event_id,
                        "type": event_type,
                        "payment_status": new_payment_status,
                        "amount": amount,
                    },
                    created_at=now,
                )
        except sqlite3.IntegrityError:
            return {
                "ok": True,
                "duplicate": True,
                "event_id": event_id,
                "order_id": order_id,
                "type": event_type,
            }

        if realtime_event is not None:
            await self.realtime.publish(order_id, "payment", realtime_event["payload"], seq=realtime_event["seq"])

        return {
            "ok": True,
            "duplicate": False,
            "event_id": event_id,
            "order_id": order_id,
            "type": event_type,
            "payment_status": new_payment_status,
        }
