from __future__ import annotations

import sqlite3
import time
import uuid

from fastapi import APIRouter, Depends, Request

from app.errors import AppError
from app.schemas import ActorResponse, AuthResponse, LoginRequest, RegisterRequest
from app.security import Actor, create_access_token, get_current_actor, hash_password, verify_password

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post("/register", response_model=AuthResponse, status_code=201)
def register(payload: RegisterRequest, request: Request) -> AuthResponse:
    db = request.app.state.db
    spatial = request.app.state.spatial
    now = time.time()
    prefix = {"customer": "cust", "restaurant": "rest", "rider": "rider", "admin": "admin"}[payload.role]
    actor_id = f"{prefix}_{uuid.uuid4().hex[:12]}"
    email = payload.email.strip().lower()
    pw_hash = hash_password(payload.password)
    lat = payload.location.lat if payload.location else None
    lng = payload.location.lng if payload.location else None

    try:
        with db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO actors (id, role, name, email, password_hash, lat, lng, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (actor_id, payload.role, payload.name.strip(), email, pw_hash, lat, lng, now),
            )
            if payload.role == "rider":
                is_online = 1 if (lat is not None and lng is not None) else 0
                conn.execute(
                    """
                    INSERT INTO riders (id, capacity, active_orders_count, is_online, is_available, last_lat, last_lng, last_seen_at, updated_at)
                    VALUES (?, ?, 0, ?, 1, ?, ?, ?, ?)
                    """,
                    (actor_id, payload.capacity, is_online, lat, lng, now if is_online else None, now),
                )
    except sqlite3.IntegrityError:
        raise AppError(409, "EMAIL_ALREADY_EXISTS", f"An account with email '{email}' already exists")

    if payload.role == "rider" and lat is not None and lng is not None:
        spatial.upsert(actor_id, lat, lng, timestamp=now)

    token = create_access_token(actor_id, payload.role, email=email)
    return AuthResponse(
        token=token,
        actor=ActorResponse(
            id=actor_id,
            name=payload.name.strip(),
            email=email,
            role=payload.role,
            location=payload.location,
            capacity=payload.capacity if payload.role == "rider" else None,
        ),
    )


@router.post("/login", response_model=AuthResponse)
def login(payload: LoginRequest, request: Request) -> AuthResponse:
    db = request.app.state.db
    email = payload.email.strip().lower()
    with db.read() as conn:
        row = conn.execute("SELECT * FROM actors WHERE email = ?", (email,)).fetchone()
        if row is None or not row["password_hash"] or not verify_password(payload.password, row["password_hash"]):
            raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

        capacity = None
        if row["role"] == "rider":
            rrow = conn.execute("SELECT capacity FROM riders WHERE id = ?", (row["id"],)).fetchone()
            capacity = int(rrow["capacity"]) if rrow else None

    token = create_access_token(row["id"], row["role"], email=row["email"])
    location = {"lat": row["lat"], "lng": row["lng"]} if row["lat"] is not None and row["lng"] is not None else None
    return AuthResponse(
        token=token,
        actor=ActorResponse(
            id=row["id"],
            name=row["name"],
            email=row["email"],
            role=row["role"],
            location=location,
            capacity=capacity,
        ),
    )


@router.get("/me", response_model=ActorResponse)
def me(request: Request, actor: Actor = Depends(get_current_actor)) -> ActorResponse:
    db = request.app.state.db
    with db.read() as conn:
        row = conn.execute("SELECT * FROM actors WHERE id = ?", (actor.id,)).fetchone()
        if row is None:
            raise AppError(404, "ACTOR_NOT_FOUND", "Authenticated actor no longer exists")
        capacity = None
        if row["role"] == "rider":
            rrow = conn.execute("SELECT capacity FROM riders WHERE id = ?", (actor.id,)).fetchone()
            capacity = int(rrow["capacity"]) if rrow else None

    location = {"lat": row["lat"], "lng": row["lng"]} if row["lat"] is not None and row["lng"] is not None else None
    return ActorResponse(
        id=row["id"],
        name=row["name"],
        email=row["email"],
        role=row["role"],
        location=location,
        capacity=capacity,
    )
