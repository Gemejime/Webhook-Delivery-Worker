"""Terminal DLQ record and audit receipt schema."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

DeliveryStatus = Literal["success", "retry_scheduled", "dlq_fatal"]


class DeliveryResult(BaseModel):
    """Outcome record emitted to ``webhook:delivery:dlq`` and ``webhook:audit:stream``."""

    model_config = ConfigDict(extra="forbid")

    delivery_id: str = Field(
        ...,
        min_length=1,
        description="Correlation ID from DeliveryTask.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Tenant identifier.",
    )
    event_type: str = Field(
        ...,
        min_length=1,
        description="Pipeline milestone event name.",
    )
    status: DeliveryStatus = Field(
        ...,
        description="Outcome classification.",
    )
    http_status: int | None = Field(
        default=None,
        ge=100,
        le=599,
        description="Downstream HTTP status code if an HTTP response was received.",
    )
    failure_reason: str | None = Field(
        default=None,
        description=(
            "Sanitized failure category (e.g., ssrf_blocked, response_bomb_64kb, "
            "redirect_blocked_3xx, http_4xx_fatal, max_retries_exceeded, network_timeout)."
        ),
    )
    attempt: int = Field(
        ...,
        ge=0,
        description="Attempt number at outcome or termination.",
    )
    timestamp_epoch: float = Field(
        ...,
        ge=0.0,
        description="Unix epoch timestamp of outcome.",
    )
    trace_id: str = Field(
        ...,
        min_length=1,
        description="OpenTelemetry correlation trace ID.",
    )
