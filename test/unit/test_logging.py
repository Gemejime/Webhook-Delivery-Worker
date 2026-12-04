"""Unit tests for structured JSON logging, recursive redaction, and stdlib sink formatting."""

import io
import json
import logging

import pytest
import structlog

from internal.telemetry.logging import configure_logging, get_logger


def test_logging_redacts_nested_sequences_exceptions_and_stdlib(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    buf = io.StringIO()
    root_logger = logging.getLogger()
    saved_handlers = list(root_logger.handlers)
    saved_level = root_logger.level
    saved_structlog_config = structlog.get_config()

    try:
        root_logger.handlers.clear()
        monkeypatch.setattr("sys.stdout", buf)
        configure_logging("INFO")

        slogger = get_logger("test.logging")
        slogger.info(
            "nested.event",
            trace_id="trace-123",
            headers=[{"Authorization": "Bearer top-secret-jwt"}],
            nested_tuple=([{"token": "tok-123", "ok": "visible"}],),
        )

        try:
            raise RuntimeError("Failed connecting to redis://user:s3cr3t@redis.internal:6379/0")
        except RuntimeError:
            slogger.exception("redis.failure", trace_id="trace-456")

        stdlib_logger = logging.getLogger("test.stdlib")
        stdlib_logger.warning("Upstream returned Authorization: Bearer stdlib-secret-token")

        lines = [json.loads(line) for line in buf.getvalue().strip().splitlines()]
        assert len(lines) == 3

        nested_record = lines[0]
        assert nested_record["trace_id"] == "trace-123"
        assert nested_record["headers"] == [{"Authorization": "[REDACTED]"}]
        assert nested_record["nested_tuple"] == [[{"token": "[REDACTED]", "ok": "visible"}]]

        exc_record = lines[1]
        assert "s3cr3t" not in exc_record["exception"]
        assert "redis://[REDACTED]@redis.internal:6379/0" in exc_record["exception"]
        assert "[REDACTED_PATH]" in exc_record["exception"]

        stdlib_record = lines[2]
        assert "stdlib-secret-token" not in stdlib_record["event"]
        assert "[REDACTED]" in stdlib_record["event"]
        assert stdlib_record["level"] == "warning"
    finally:
        for handler in list(root_logger.handlers):
            handler.close()
        root_logger.handlers[:] = saved_handlers
        root_logger.setLevel(saved_level)
        structlog.configure(**saved_structlog_config)


def test_sanitize_string_redacts_complete_authorization_header_across_schemes() -> None:
    from internal.telemetry.logging import _sanitize_string

    assert (
        _sanitize_string("Authorization: CustomScheme secret-part-1 secret-part-2, Host: api")
        == "Authorization: [REDACTED], Host: api"
    )
    assert (
        _sanitize_string('Authorization="Digest token123 realm456"; X-Ok=1')
        == 'Authorization="[REDACTED]"; X-Ok=1'
    )
    assert (
        _sanitize_string(
            'Authorization: Digest username="Mufasa", realm="testrealm@host.com", '
            'nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093", Host: api'
        )
        == "Authorization: [REDACTED], Host: api"
    )
