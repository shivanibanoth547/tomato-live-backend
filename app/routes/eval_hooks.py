from __future__ import annotations

from fastapi import APIRouter, Request

from app.errors import AppError
from app.schemas import EvalActorsRequest, EvalActorsResponse

router = APIRouter(prefix="/api/eval", tags=["Evaluation Hooks"])


@router.post("/actors", response_model=EvalActorsResponse)
def create_eval_actors(payload: EvalActorsRequest, request: Request):
    """Create isolated test actors and JWT tokens for automated evaluations.

    Enabled only when ENABLE_EVAL_HOOKS=true.
    """
    if not request.app.state.settings.enable_eval_hooks:
        raise AppError(404, "EVAL_HOOKS_DISABLED", "Evaluation hooks are disabled on this deployment")
    return request.app.state.eval_hooks.seed_actors(payload)
