from __future__ import annotations

from app.errors import AppError

ORDER_STATUSES = {
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
}

TERMINAL_STATUSES = {"DELIVERED", "CANCELLED"}

# Allowed transitions: current_status -> {next_status: allowed_roles}
ALLOWED_TRANSITIONS: dict[str, dict[str, set[str]]] = {
    "PLACED": {
        "ACCEPTED": {"restaurant", "admin"},
        "CANCELLED": {"customer", "restaurant", "admin"},
    },
    "ACCEPTED": {
        "READY": {"restaurant", "admin"},
        "CANCELLED": {"customer", "restaurant", "admin"},
    },
    "READY": {
        "PICKED_UP": {"rider", "admin"},
        "CANCELLED": {"restaurant", "admin"},
    },
    "PICKED_UP": {
        "DELIVERED": {"rider", "admin"},
    },
    "DELIVERED": {},
    "CANCELLED": {},
}


def normalize_status(raw: str) -> str:
    status = raw.strip().upper()
    if status not in ORDER_STATUSES:
        raise AppError(
            422,
            "INVALID_ORDER_STATUS",
            f"Unknown order status '{raw}'",
            {"valid_statuses": sorted(ORDER_STATUSES)},
        )
    return status


def validate_transition(current: str, target: str, role: str) -> None:
    if current in TERMINAL_STATUSES:
        raise AppError(
            409,
            "ILLEGAL_STATE_TRANSITION",
            f"Order is in terminal state '{current}' and cannot transition to '{target}'",
            {"current_status": current, "target_status": target},
        )

    transitions = ALLOWED_TRANSITIONS.get(current, {})
    if target not in transitions:
        raise AppError(
            409,
            "ILLEGAL_STATE_TRANSITION",
            f"Cannot transition order from '{current}' to '{target}'",
            {
                "current_status": current,
                "target_status": target,
                "allowed_next": sorted(transitions.keys()),
            },
        )

    allowed_roles = transitions[target]
    if role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN_TRANSITION",
            f"Role '{role}' cannot transition order from '{current}' to '{target}'",
            {"allowed_roles": sorted(allowed_roles)},
        )
