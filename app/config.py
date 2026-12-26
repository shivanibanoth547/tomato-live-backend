from __future__ import annotations

from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Tomato Live Backend"
    env: str = "development"
    host: str = "0.0.0.0"
    port: int = 8000

    # Database
    database_path: str = "./tomato_live.db"

    # Optional Redis GEO backend
    redis_url: str = ""

    # Auth
    jwt_secret: str = "tomato-live-dev-secret-change-in-production-32bytes!"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # Evaluation hooks (must be explicitly enabled via env var in deployment)
    enable_eval_hooks: bool = False

    # Payment webhook verification
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    # Rider presence & location store
    rider_offline_seconds: int = 60
    presence_sweep_interval_seconds: float = 5.0
    location_flush_interval_seconds: float = 2.0

    # Dispatch worker & offer tuning
    offer_ttl_seconds: int = 30
    dispatch_radius_km: float = 5.0
    dispatch_max_radius_km: float = 15.0
    dispatch_poll_interval_seconds: float = 0.5
    dispatch_retry_delay_seconds: float = 3.0
    offer_sweep_interval_seconds: float = 1.0
    dispatch_worker_count: int = 2

    # ETA tuning
    default_city_speed_kmh: float = 24.0
    road_distance_factor: float = 1.3
    pickup_dwell_seconds: int = 120
    default_prep_seconds: int = 600

    # Delay SLA thresholds (seconds)
    kitchen_delay_sla_seconds: int = 900
    dispatch_delay_sla_seconds: int = 180
    delivery_delay_sla_seconds: int = 2400

    # Bonus: Batching 2 orders on one route
    batching_enabled: bool = True
    batch_max_pickup_detour_km: float = 1.5
    batch_max_dropoff_detour_km: float = 2.5

    # Bonus: Rate limiting
    rate_limit_enabled: bool = True
    rate_limit_default_per_minute: int = 600
    rate_limit_ping_per_minute: int = 6000
    rate_limit_eval_per_minute: int = 1200

    # AI Support (optional Gemini integration; deterministic grounded tool-caller fallback)
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"

    # Background tasks toggle (can be disabled if tests want manual stepping)
    enable_background_workers: bool = True


@lru_cache
def get_settings() -> Settings:
    return Settings()
