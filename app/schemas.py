from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, ConfigDict, Field, model_validator


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, examples=[12.9716])
    lng: float = Field(..., ge=-180.0, le=180.0, examples=[77.5946])


# ---- Auth ----

class RegisterRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    email: str = Field(..., min_length=3, max_length=254)
    password: str = Field(..., min_length=6, max_length=128)
    role: Literal["customer", "restaurant", "rider", "admin"] = "customer"
    location: LatLng | None = None
    capacity: int = Field(default=2, ge=1, le=10, description="Rider carrying capacity")


class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=254)
    password: str = Field(..., min_length=1, max_length=128)


class ActorResponse(BaseModel):
    id: str
    name: str
    email: str | None = None
    role: str
    location: LatLng | None = None
    capacity: int | None = None


class AuthResponse(BaseModel):
    token: str
    actor: ActorResponse


# ---- Orders ----

class OrderItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=160)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(..., ge=0.0, le=100000.0)


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(..., min_length=1)
    items: list[OrderItem] = Field(..., min_length=1, max_length=100)
    pickup: LatLng | None = Field(
        default=None,
        description="Optional pickup coordinates; defaults to the restaurant's registered location.",
    )
    dropoff: LatLng
    currency: str = Field(default="INR", min_length=3, max_length=3)
    prep_seconds: int = Field(default=600, ge=30, le=7200)
    notes: str | None = Field(default=None, max_length=500)


class UpdateOrderStatusRequest(BaseModel):
    status: str = Field(..., min_length=1, examples=["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"])
    reason: str | None = Field(default=None, max_length=300)


class RiderLocationSnapshot(BaseModel):
    rider_id: str
    lat: float
    lng: float
    heading: float | None = None
    speed_kmh: float | None = None
    last_seen_at: float
    is_online: bool


class OrderResponse(BaseModel):
    id: str
    status: str
    total: float
    currency: str
    payment_status: str
    customer_id: str
    restaurant_id: str
    assigned_rider_id: str | None = None
    is_batched: bool = False
    batch_group_id: str | None = None
    surge_multiplier: float = 1.0
    items: list[OrderItem]
    pickup: LatLng
    dropoff: LatLng
    eta_seconds: int | None = None
    eta_minutes: float | None = None
    rider_location: RiderLocationSnapshot | None = None
    status_version: int = 1
    cancellation_reason: str | None = None
    notes: str | None = None
    created_at: float
    updated_at: float
    paid_at: float | None = None
    accepted_at: float | None = None
    ready_at: float | None = None
    assigned_at: float | None = None
    picked_up_at: float | None = None
    delivered_at: float | None = None
    cancelled_at: float | None = None


class OrderListResponse(BaseModel):
    orders: list[OrderResponse]


# ---- Riders & Offers ----

class RiderLocationPingRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=180.0)
    timestamp: float | None = None


class RiderAvailabilityRequest(BaseModel):
    is_available: bool


class OfferItem(BaseModel):
    offer_id: str
    order_id: str
    status: str
    distance_km: float
    score: float
    surge_multiplier: float = 1.0
    is_batched: bool = False
    round_number: int = 1
    pickup: LatLng | None = None
    dropoff: LatLng | None = None
    created_at: float
    expires_at: float
    responded_at: float | None = None


class RiderOffersResponse(BaseModel):
    offers: list[OfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
    is_batched: bool = False
    batch_group_id: str | None = None
    eta_seconds: int | None = None
    rider_active_orders: int
    rider_capacity: int


# ---- Payments ----

class PaymentWebhookData(BaseModel):
    model_config = ConfigDict(extra="allow")
    order_id: str = Field(..., min_length=1)
    amount: float | None = Field(default=None, ge=0.0)


class PaymentWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str = Field(..., min_length=1)
    type: str = Field(..., min_length=1)
    data: PaymentWebhookData


# ---- AI Support ----

class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1)
    question: str = Field(..., min_length=1, max_length=1000)


class ToolCallRecord(BaseModel):
    tool: str
    args: dict[str, Any]
    summary: str


class DelayClassification(BaseModel):
    is_late: bool
    code: str
    severity: Literal["NONE", "LOW", "MEDIUM", "HIGH"]
    reason: str
    recommended_action: str


class SupportAskResponse(BaseModel):
    order_id: str
    answer: str
    status: str | None = None
    payment_status: str | None = None
    eta_seconds: int | None = None
    eta_minutes: float | None = None
    delay_classification: DelayClassification
    tool_calls: list[ToolCallRecord]
    grounded: bool = True
    provider: str


# ---- Eval Hooks ----

class EvalActorsRequest(BaseModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=200)
    customers: int = Field(default=1, ge=0, le=500)
    near: LatLng = Field(default_factory=lambda: LatLng(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]


# ---- Ops / Surge ----

class SurgeOverrideRequest(BaseModel):
    zone_key: str = Field(default="*", min_length=1, max_length=64, description="Grid cell 'lat:lng' or '*' for global")
    multiplier: float = Field(..., ge=1.0, le=5.0)
    reason: str | None = Field(default=None, max_length=200)
    duration_seconds: int | None = Field(default=None, ge=10, le=86400)


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    request_id: str | None = None


class ErrorEnvelope(BaseModel):
    error: ErrorDetail
