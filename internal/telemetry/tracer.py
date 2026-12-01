"""OpenTelemetry distributed tracing setup and span helpers."""

from opentelemetry import trace
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider


def configure_tracing(service_name: str = "rag-webhook-delivery-worker") -> TracerProvider:
    """Initialize the global OpenTelemetry ``TracerProvider``."""
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    trace.set_tracer_provider(provider)
    return provider


def get_tracer(name: str = "rag-webhook-delivery-worker") -> trace.Tracer:
    """Return an OpenTelemetry ``Tracer`` bound to ``name``."""
    return trace.get_tracer(name)
