from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from app.schemas import SupportAskRequest, SupportAskResponse
from app.security import Actor, get_current_actor

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask(
    payload: SupportAskRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
):
    """Answer order status and delay questions strictly from live order data via tool calls."""
    return await request.app.state.support.ask(payload.order_id, payload.question, actor)
