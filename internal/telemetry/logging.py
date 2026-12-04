"""Structured JSON logging with mandatory secret and PII redaction."""

import logging
import re
import sys
from collections.abc import Mapping, MutableMapping
from typing import Any

import structlog

_REDACTED = "[REDACTED]"
_REDACTED_PATH = "[REDACTED_PATH]"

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

_URL_CREDENTIAL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^\s/@]+)@")
_AUTH_SCHEME_RE = re.compile(r"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+")
_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(?P<prefix>Authorization\s*[:=]\s*)"
    r"(?:(?P<quote>[\"'])(?:\\.|(?!(?P=quote)).)*(?P=quote)"
    r"|Digest\b(?:[^\r\n,]|,(?!\s*[A-Za-z0-9-]+\s*:))*"
    r"|[^\s,;\"'\r\n\})\]]+(?:[ \t]+[^\s,;\"'\r\n\})\]]+)*)"
)
_TRACEBACK_FILE_RE = re.compile(r'File "([^"]+)"')
_INTERNAL_PATH_RE = re.compile(
    r"(?:[A-Za-z]:\\[^\s'\",)]+|/(?:app|home|Users|var|etc|opt|srv|usr|tmp)/[^\s'\",)]+)"
)


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    if lowered in _SAFE_ALLOWLIST_KEYS:
        return False
    return any(fragment in lowered for fragment in _SENSITIVE_KEY_FRAGMENTS)


def _redact_auth_header(match: re.Match[str]) -> str:
    prefix = match.group("prefix")
    quote = match.group("quote")
    if quote is not None:
        return f"{prefix}{quote}{_REDACTED}{quote}"
    return f"{prefix}{_REDACTED}"


def _sanitize_string(value: str) -> str:
    sanitized = _URL_CREDENTIAL_RE.sub(rf"\1{_REDACTED}@", value)
    sanitized = _AUTH_HEADER_RE.sub(_redact_auth_header, sanitized)
    sanitized = _AUTH_SCHEME_RE.sub(rf"\1 {_REDACTED}", sanitized)
    return sanitized


def _sanitize_trace_text(value: str) -> str:
    sanitized = _sanitize_string(value)
    sanitized = _TRACEBACK_FILE_RE.sub(f'File "{_REDACTED_PATH}"', sanitized)
    sanitized = _INTERNAL_PATH_RE.sub(_REDACTED_PATH, sanitized)
    return sanitized


def _sanitize_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return _redact_mapping(value)
    if isinstance(value, list):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_sanitize_value(item) for item in value)
    if isinstance(value, str):
        return _sanitize_string(value)
    return value


def _redact_mapping(data: Mapping[str, Any]) -> dict[str, Any]:
    sanitized: dict[str, Any] = {}
    for key, value in data.items():
        key_str = str(key)
        if _is_sensitive_key(key_str):
            sanitized[key_str] = _REDACTED
        elif key_str in ("exception", "stack") and isinstance(value, str):
            sanitized[key_str] = _sanitize_trace_text(value)
        else:
            sanitized[key_str] = _sanitize_value(value)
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

    shared_pre_chain: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_pre_chain,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            redact_sensitive_fields,
            structlog.processors.JSONRenderer(),
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    logging.basicConfig(
        handlers=[handler],
        level=numeric_level,
        force=True,
    )

    structlog.configure(
        processors=[
            *shared_pre_chain,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> Any:
    """Return a bound structlog logger."""
    return structlog.get_logger(name)
