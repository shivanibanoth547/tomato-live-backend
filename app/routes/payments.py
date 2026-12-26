from __future__ import annotations

from fastapi import APIRouter, Header, Request

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
):
    """Receive signed payment provider webhooks.

    Verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`,
    enforces replay window tolerance, and processes events idempotently.
    """
    raw_body = await request.body()
    return await request.app.state.payments.handle_webhook(raw_body, x_signature)
