"""12-factor application configuration via pydantic-settings."""

import socket
from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_ROOT_ENV_FILE = _PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    """Runtime settings for ``rag-webhook-delivery-worker``."""

    model_config = SettingsConfigDict(
        env_file=(_ROOT_ENV_FILE, ".env"),
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    SERVICE_NAME: str = "rag-webhook-delivery-worker"
    LOG_LEVEL: str = "INFO"

    # Redis 7.2 connection & stream/ZSET keys
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_CLUSTER_ADDRS: str | None = None
    REDIS_PASSWORD: str | None = None
    STREAM_KEY: str = "{webhook}:delivery:stream"
    CONSUMER_GROUP: str = "rag-webhook-delivery-workers"
    CONSUMER_NAME: str = Field(default_factory=socket.gethostname)
    RETRY_ZSET_KEY: str = "{webhook}:retry:zset"
    DLQ_STREAM_KEY: str = "webhook:delivery:dlq"
    AUDIT_STREAM_KEY: str = "webhook:audit:stream"
    STREAM_READ_COUNT: int = Field(default=64, ge=1, le=1000)
    STREAM_BLOCK_MS: int = Field(default=1000, ge=50, le=30000)

    # Local per-tenant token bucket & concurrency bulkheads
    TENANT_BUCKET_CAPACITY: int = Field(default=50, ge=1)
    TENANT_BUCKET_REFILL_RATE: float = Field(default=25.0, gt=0.0)
    TENANT_MAX_INFLIGHT: int = Field(default=25, ge=1)
    MAX_CONCURRENT_DISPATCHES: int = Field(default=2500, ge=1)

    # Transport, DNS & response guard limits
    RESPONSE_MAX_BYTES: int = Field(default=65536, ge=1, le=65536)
    DNS_TIMEOUT_SECONDS: float = Field(default=2.0, gt=0.0)
    HTTP_CONNECT_TIMEOUT_SECONDS: float = Field(default=5.0, gt=0.0)
    HTTP_READ_TIMEOUT_SECONDS: float = Field(default=10.0, gt=0.0)
    HTTP_KEEPALIVE_EXPIRY_SECONDS: float = Field(default=10.0, gt=0.0, le=10.0)
    HTTP_MAX_CONNECTIONS: int = Field(default=2500, ge=1)
    HTTP_MAX_KEEPALIVE_CONNECTIONS: int = Field(default=256, ge=1)

    # Signing secrets storage
    SIGNING_SECRETS_PATH: str | None = None

    # Retry & exponential backoff with full jitter
    BACKOFF_BASE_SECONDS: float = Field(default=1.0, gt=0.0, allow_inf_nan=False)
    BACKOFF_MAX_SECONDS: float = Field(default=60.0, gt=0.0, allow_inf_nan=False)
    MAX_RETRIES: int = Field(default=5, ge=0)

    # Operational HTTP server & delayed poller settings
    HTTP_HOST: str = "0.0.0.0"  # nosec B104
    HTTP_PORT: int = Field(default=8080, ge=1, le=65535)
    POLLER_INTERVAL_SECONDS: float = Field(default=0.5, gt=0.0)
    POLLER_BATCH_SIZE: int = Field(default=100, ge=1, le=1000)
    SHUTDOWN_DRAIN_SECONDS: float = Field(default=15.0, gt=0.0)

    @field_validator("SIGNING_SECRETS_PATH", "REDIS_CLUSTER_ADDRS", "REDIS_PASSWORD", mode="before")
    @classmethod
    def _empty_optional_str_to_none(cls, value: str | None) -> str | None:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("CONSUMER_NAME", mode="before")
    @classmethod
    def _empty_consumer_name_to_hostname(cls, value: str | None) -> str:
        if value is None or (isinstance(value, str) and not value.strip()):
            return socket.gethostname()
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
