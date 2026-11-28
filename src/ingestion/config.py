"""Runtime settings for the ingestion package, read from environment variables.

Every value has a safe default so unit tests can build Settings() without any env.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

MAX_REQUESTS_PER_MINUTE = 60  # iNaturalist asks for <= 60 req/min


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # --- iNaturalist API
    api_base_url: str = field(default_factory=lambda: _env(
        "INAT_API_BASE_URL", "https://api.inaturalist.org/v1"))
    user_agent: str = field(default_factory=lambda: _env(
        "INAT_USER_AGENT",
        "BrazilianBiodiversityIntelligence/0.3 (data-engineering portfolio; Bronze ingestion; "
        "python-requests)"))
    requests_per_minute: float = field(default_factory=lambda: float(_env(
        "INAT_REQUESTS_PER_MINUTE", "50")))
    daily_request_budget: int = field(default_factory=lambda: int(_env(
        "INAT_DAILY_REQUEST_BUDGET", "9000")))
    timeout_s: float = field(default_factory=lambda: float(_env("INAT_TIMEOUT_S", "60")))
    max_retries_5xx: int = field(default_factory=lambda: int(_env("INAT_MAX_RETRIES_5XX", "5")))
    max_retries_429: int = field(default_factory=lambda: int(_env("INAT_MAX_RETRIES_429", "6")))
    per_page: int = field(default_factory=lambda: int(_env("INAT_PER_PAGE", "200")))
    locale: str = field(default_factory=lambda: _env("INAT_LOCALE", "pt-BR"))
    place_id: int = field(default_factory=lambda: int(_env("INAT_PLACE_ID", "6878")))

    # --- MinIO / Bronze
    s3_endpoint_url: str = field(default_factory=lambda: _env("BBI_S3_ENDPOINT_URL",
                                                              "http://minio:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("BBI_S3_ACCESS_KEY", ""))
    s3_secret_key: str = field(default_factory=lambda: _env("BBI_S3_SECRET_KEY", ""))
    bronze_bucket: str = field(default_factory=lambda: _env("BBI_BRONZE_BUCKET", "bronze"))
    bronze_prefix: str = field(default_factory=lambda: _env("BBI_BRONZE_PREFIX", "inaturalist"))

    # --- PostgreSQL (metadata schema, etl_user)
    pg_host: str = field(default_factory=lambda: _env("BBI_PG_HOST", "postgres"))
    pg_port: int = field(default_factory=lambda: int(_env("BBI_PG_PORT", "5432")))
    pg_dbname: str = field(default_factory=lambda: _env("BBI_PG_DB", "biodiversity_dw"))
    pg_user: str = field(default_factory=lambda: _env("BBI_PG_USER", "etl_user"))
    pg_password: str = field(default_factory=lambda: _env("BBI_PG_PASSWORD", ""))

    def __post_init__(self) -> None:
        if not 0 < self.requests_per_minute <= MAX_REQUESTS_PER_MINUTE:
            raise ValueError(
                f"INAT_REQUESTS_PER_MINUTE must be in (0, {MAX_REQUESTS_PER_MINUTE}], "
                f"got {self.requests_per_minute}")
        if not 1 <= self.per_page <= 200:
            raise ValueError(f"INAT_PER_PAGE must be in [1, 200], got {self.per_page}")
        if self.daily_request_budget <= 0:
            raise ValueError("INAT_DAILY_REQUEST_BUDGET must be > 0")
