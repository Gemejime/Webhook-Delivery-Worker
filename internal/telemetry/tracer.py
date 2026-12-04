"""OpenTelemetry distributed tracing setup and span helpers."""

from opentelemetry import trace
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider


def configure_tracing(
    service_name: str = "rag-webhook-delivery-worker",
    *,
    span_processor: SpanProcessor | None = None,
) -> TracerProvider:
    """Initialize the global OpenTelemetry ``TracerProvider``.

    If ``span_processor`` is provided, it is registered on the provider.
    In containerized deployments without an explicit processor, spans are exported
    when the process is launched under an external OpenTelemetry collector/SDK
    injector (such as ``opentelemetry-instrument`` or Kubernetes OTel operator
    auto-instrumentation).
    """
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    if span_processor is not None:
        provider.add_span_processor(span_processor)
    trace.set_tracer_provider(provider)
    return provider


def get_tracer(name: str = "rag-webhook-delivery-worker") -> trace.Tracer:
    """Return an OpenTelemetry ``Tracer`` bound to ``name``."""
    return trace.get_tracer(name)
