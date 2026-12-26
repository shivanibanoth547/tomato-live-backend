from __future__ import annotations

import threading
import time
from collections import deque

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from app.errors import error_response


class SlidingWindowRateLimiter:
    """Thread-safe sliding window rate limiter (Bonus feature)."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._buckets: dict[str, deque[float]] = {}

    def allow(self, key: str, limit: int, window_seconds: float = 60.0) -> tuple[bool, int, int]:
        now = time.monotonic()
        cutoff = now - window_seconds
        with self._lock:
            dq = self._buckets.get(key)
            if dq is None:
                dq = deque()
                self._buckets[key] = dq
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= limit:
                retry_after = max(1, int(window_seconds - (now - dq[0])) + 1)
                return False, 0, retry_after
            dq.append(now)
            remaining = max(0, limit - len(dq))
            return True, remaining, 0

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, limiter: SlidingWindowRateLimiter, settings) -> None:
        super().__init__(app)
        self.limiter = limiter
        self.settings = settings

    async def dispatch(self, request: Request, call_next) -> Response:
        path = request.url.path
        if (
            not self.settings.rate_limit_enabled
            or path in {"/health", "/docs", "/redoc", "/openapi.json"}
            or path.endswith("/track")
        ):
            return await call_next(request)

        client_ip = request.client.host if request.client else "unknown"
        if path.endswith("/location"):
            bucket = "ping"
            limit = self.settings.rate_limit_ping_per_minute
        elif path.startswith("/api/eval/"):
            bucket = "eval"
            limit = self.settings.rate_limit_eval_per_minute
        else:
            bucket = "default"
            limit = self.settings.rate_limit_default_per_minute

        # Use token tail when authenticated so multi-actor test clients from 1 IP aren't throttled unfairly
        auth = request.headers.get("authorization", "")
        identity = auth[-16:] if auth else client_ip
        key = f"{bucket}:{identity}"

        allowed, remaining, retry_after = self.limiter.allow(key, limit=limit, window_seconds=60.0)
        if not allowed:
            return error_response(
                request,
                429,
                "RATE_LIMITED",
                f"Rate limit exceeded ({limit} requests per minute for {bucket})",
                {"bucket": bucket, "limit": limit, "retry_after_seconds": retry_after},
                headers={
                    "Retry-After": str(retry_after),
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response
