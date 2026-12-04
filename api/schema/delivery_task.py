"""Inbound webhook delivery task schema."""

from typing import Any

from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field, model_validator


class DeliveryTask(BaseModel):
    """Inbound delivery task consumed from ``webhook:delivery:stream``."""

    model_config = ConfigDict(extra="forbid")

    delivery_id: str = Field(
        ...,
        min_length=1,
        description="Unique identifier for idempotency and audit correlation.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Tenant namespace identifier used for local token-bucket bulkheads.",
    )
    target_url: AnyHttpUrl = Field(
        ...,
        description="Destination HTTPS/HTTP webhook URL (resolved and IP-pinned pre-flight).",
    )
    event_type: str = Field(
        ...,
        min_length=1,
        description="RAG pipeline milestone event name.",
    )
    payload: dict[str, Any] = Field(
        ...,
        description="JSON webhook body serialized deterministically for HMAC-SHA256 signing.",
    )
    signing_secret_ref: str = Field(
        ...,
        min_length=1,
        description="Reference key to resolve the tenant HMAC secret from local/cached store.",
    )
    attempt: int = Field(
        default=0,
        ge=0,
        description="Current delivery attempt counter (0 on initial delivery).",
    )
    max_retries: int = Field(
        default=5,
        ge=0,
        description="Maximum retry attempts before DLQ routing.",
    )
    trace_id: str = Field(
        ...,
        min_length=1,
        description="OpenTelemetry correlation trace ID.",
    )

    @model_validator(mode="after")
    def validate_attempt_bounds(self) -> "DeliveryTask":
        """Ensure attempt counter never exceeds max_retries."""
        if self.attempt > self.max_retries:
            raise ValueError(
                f"attempt ({self.attempt}) must be <= max_retries ({self.max_retries})"
            )
        return self
