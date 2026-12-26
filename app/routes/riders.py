from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from app.schemas import (
    AcceptOfferResponse,
    RiderAvailabilityRequest,
    RiderLocationPingRequest,
    RiderOffersResponse,
)
from app.security import Actor, get_current_actor, require_roles

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


@router.get("/nearby")
def get_nearby_riders(
    request: Request,
    lat: float = Query(..., ge=-90.0, le=90.0),
    lng: float = Query(..., ge=-180.0, le=180.0),
    radius_km: float = Query(default=5.0, gt=0.0, le=50.0),
    _: Actor = Depends(require_roles("admin", "restaurant")),
):
    riders = request.app.state.riders.nearby_riders(lat, lng, radius_km)
    return {"riders": riders, "count": len(riders), "radius_km": radius_km}


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    payload: RiderLocationPingRequest,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
):
    return await request.app.state.riders.ingest_location(rider_id, payload, actor)


@router.patch("/{rider_id}/availability")
def update_rider_availability(
    rider_id: str,
    payload: RiderAvailabilityRequest,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
):
    return request.app.state.riders.set_availability(rider_id, payload.is_available, actor)


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
def get_rider_offers(
    rider_id: str,
    request: Request,
    include_all: bool = Query(default=False),
    actor: Actor = Depends(get_current_actor),
):
    offers = request.app.state.dispatch.list_rider_offers(rider_id, actor, include_all=include_all)
    return {"offers": offers}


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
):
    return await request.app.state.dispatch.accept_offer(rider_id, offer_id, actor)


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
):
    return await request.app.state.dispatch.reject_offer(rider_id, offer_id, actor)
