from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from app.schemas import SurgeOverrideRequest
from app.security import Actor, require_roles

router = APIRouter(tags=["Ops & Admin"])


@router.get("/api/ops/stats")
def ops_stats(
    request: Request,
    _: Actor = Depends(require_roles("admin")),
):
    db = request.app.state.db
    spatial = request.app.state.spatial
    settings = request.app.state.settings
    dispatch = request.app.state.dispatch
    riders_svc = request.app.state.riders
    realtime = request.app.state.realtime

    with db.read() as conn:
        order_counts = {
            r["status"]: int(r["cnt"])
            for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status").fetchall()
        }
        job_counts = {
            r["status"]: int(r["cnt"])
            for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM dispatch_jobs GROUP BY status").fetchall()
        }
        offer_counts = {
            r["status"]: int(r["cnt"])
            for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM dispatch_offers GROUP BY status").fetchall()
        }
        rider_stats = conn.execute(
            """
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN is_online = 1 THEN 1 ELSE 0 END) AS online,
                   SUM(CASE WHEN active_orders_count > 0 THEN 1 ELSE 0 END) AS busy,
                   SUM(active_orders_count) AS active_orders_carried
            FROM riders
            """
        ).fetchone()
        double_assigned = conn.execute(
            """
            SELECT COUNT(*) AS cnt FROM (
                SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED'
                GROUP BY order_id HAVING COUNT(*) > 1
            )
            """
        ).fetchone()["cnt"]
        over_capacity = conn.execute(
            "SELECT COUNT(*) AS cnt FROM riders WHERE active_orders_count > capacity"
        ).fetchone()["cnt"]

    return {
        "spatial_backend": request.app.state.spatial_backend,
        "orders_by_status": order_counts,
        "dispatch_queue": job_counts,
        "offers_by_status": offer_counts,
        "dispatch_metrics": {
            "offers_created": dispatch.offers_created,
            "offers_accepted": dispatch.offers_accepted,
            "offers_expired": dispatch.offers_expired,
            "offers_rejected": dispatch.offers_rejected,
            "batched_assignments": dispatch.batched_assignments,
        },
        "riders": {
            "total": int(rider_stats["total"] or 0),
            "online_db": int(rider_stats["online"] or 0),
            "online_spatial": spatial.count_online(settings.rider_offline_seconds),
            "busy": int(rider_stats["busy"] or 0),
            "active_orders_carried": int(rider_stats["active_orders_carried"] or 0),
            "total_location_pings": getattr(spatial, "total_pings", 0),
            "flushed_db_writes": riders_svc.flushed_writes,
            "offline_transitions": riders_svc.offline_transitions,
        },
        "invariants": {
            "double_assigned_orders": int(double_assigned),
            "riders_over_capacity": int(over_capacity),
        },
        "realtime": realtime.stats(),
    }


@router.get("/api/ops/delays")
def ops_delays(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    _: Actor = Depends(require_roles("admin")),
):
    return request.app.state.support.list_ops_delays(limit=limit)


@router.get("/api/ops/surge")
def ops_surge(
    request: Request,
    _: Actor = Depends(require_roles("admin")),
):
    return request.app.state.surge.snapshot()


@router.post("/api/admin/surge")
def set_surge_override(
    payload: SurgeOverrideRequest,
    request: Request,
    _: Actor = Depends(require_roles("admin")),
):
    return request.app.state.surge.set_override(
        zone=payload.zone_key,
        multiplier=payload.multiplier,
        reason=payload.reason,
        duration_seconds=payload.duration_seconds,
    )
