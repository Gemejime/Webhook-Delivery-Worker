"""Structured JSON logging with mandatory secret and PII redaction."""

import logging
import sys
from collections.abc import MutableMapping
from typing import Any

import structlog

_REDACTED = "[REDACTED]"

_SENSITIVE_KEY_FRAGMENTS: tuple[str, ...] = (
    "authorization",
    "secret",
    "password",
    "token",
    "dsn",
    "redis_url",
    "payload",
    "raw_body",
    "signature",
)

_SAFE_ALLOWLIST_KEYS: frozenset[str] = frozenset({"signing_secret_ref"})


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    if lowered in _SAFE_ALLOWLIST_KEYS:
        return False
    return any(fragment in lowered for fragment in _SENSITIVE_KEY_FRAGMENTS)


def _redact_mapping(data: MutableMapping[str, Any]) -> dict[str, Any]:
    sanitized: dict[str, Any] = {}
    for key, value in data.items():
        if _is_sensitive_key(key):
            sanitized[key] = _REDACTED
        elif isinstance(value, MutableMapping):
            sanitized[key] = _redact_mapping(value)
        else:
            sanitized[key] = value
    return sanitized


def redact_sensitive_fields(
    _logger: Any,
    _method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    """Structlog processor that redacts credentials, secrets, auth headers, and payloads."""
    return _redact_mapping(event_dict)


def configure_logging(log_level: str = "INFO") -> None:
    """Configure structlog and stdlib logging to emit structured JSON lines."""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)

    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=numeric_level,
        force=True,
    )

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.stdlib.add_logger_name,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            redact_sensitive_fields,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> Any:
    """Return a bound structlog logger."""
    return structlog.get_logger(name)
