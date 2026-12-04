# Phase 2 Implementation Plan: Transport Engine & Response Guards

## 1. Goal
Implement **Phase 2: Transport Engine & Response Guards** for `rag-webhook-delivery-worker` as specified in [`.ai/progress-tracker.md`](../.ai/progress-tracker.md), [`.ai/architecture.md`](../.ai/architecture.md), [`.ai/code-standards.md`](../.ai/code-standards.md), [`.ai/doc-api.md`](../.ai/doc-api.md), [`.ai/security.md`](../.ai/security.md), and `tasks/RAG Webhook Delivery Worker Plan.pdf`.

## 2. Deliverables & Files

1. **Configuration Extensions (`internal/config/settings.py`)**:
   - Add transport pool settings sized for the `>= 2,500` concurrent egress connections SLO: `HTTP_MAX_CONNECTIONS` (default `2500`, `ge=1`), `HTTP_MAX_KEEPALIVE_CONNECTIONS` (default `256`, `ge=1`), and optional `SIGNING_SECRETS_PATH: str | None = None` for local mounted secret storage.

2. **Short-Keepalive Async HTTP Client Pool (`internal/transport/client_pool.py`)**:
   - `WebhookClientPool`: Manages an `httpx.AsyncClient` backed by `PinnedHTTPTransport` (`internal/transport/pinned_transport.py`) with `follow_redirects=False`, `keepalive_expiry <= 10.0` seconds (`settings.HTTP_KEEPALIVE_EXPIRY_SECONDS`), `max_connections=settings.HTTP_MAX_CONNECTIONS`, `max_keepalive_connections=settings.HTTP_MAX_KEEPALIVE_CONNECTIONS`, and `httpx.Timeout` (`connect=HTTP_CONNECT_TIMEOUT_SECONDS`, `read=HTTP_READ_TIMEOUT_SECONDS`, `write=HTTP_READ_TIMEOUT_SECONDS`, `pool=HTTP_CONNECT_TIMEOUT_SECONDS`).
   - Exposes `async def post_webhook(self, url: str, *, content: bytes, headers: dict[str, str], max_response_bytes: int | None = None) -> BoundedResponse` (accepting pre-serialized signed `bytes` so wire bytes match the HMAC signature exactly, preserving `Host` and TLS SNI via `PinnedHTTPTransport`, streaming via `client.stream("POST", ...)` + `read_bounded_response`) and clean async lifecycle (`__aenter__`, `__aexit__`, `aclose()`).

3. **64 KB Streaming Response Bomb Guard (`internal/transport/response_guard.py`)**:
   - `ResponseBombError(Exception)`: Raised when downstream response exceeds `max_bytes` (`65,536` bytes / `64 KB`), carrying `bytes_read` and `status_code`.
   - `BoundedResponse` dataclass: `status_code`, `headers`, `body` (raw, un-decompressed wire bytes so <64 KB compressed gzip bombs cannot expand in memory), `bytes_read`.
   - `async def read_bounded_response(response: httpx.Response, *, max_bytes: int = 65536) -> BoundedResponse`: Enforces a hard maximum of `65,536` bytes (rejecting any caller-supplied `max_bytes > 65536` or `< 1` while preserving lower limits), checks `Content-Length` upfront (calling `await response.aclose()` and raising `ResponseBombError` immediately if a valid integer header exceeds `max_bytes`), streams raw wire bytes via `response.aiter_raw()` (never auto-decompressing), and immediately calls `await response.aclose()` to sever the TCP socket as soon as `bytes_read > max_bytes`.

4. **HMAC-SHA256 Signing Engine (`internal/security/signer.py`)**:
   - `SecretResolver` protocol + in-memory cached secret store implementations (in-memory mapping and preloaded/cached local mounted JSON/directory secret store; never per-request disk I/O, never pod-to-pod HTTP to `rag-kb-catalog-service`, and never logged).
   - `WebhookSigner`: Serializes `payload` deterministically (`json.dumps(..., separators=(",", ":"), sort_keys=True).encode("utf-8")`), computes `HMAC-SHA256` hex digest over `f"{timestamp}.".encode("utf-8") + body_bytes` (accepting optional `timestamp: int | None = None` for deterministic test vectors, defaulting to `int(time.time())`), and returns `(body_bytes, headers)` with:
     - `Content-Type: application/json`
     - `X-Signature-256: sha256=<hex_digest>`
     - `X-Timestamp: <unix_epoch_seconds>`
     - `X-Delivery-ID: <delivery_id>`
     - `User-Agent: rag-webhook-delivery-worker/1.0`
   - Meets `P99 <= 0.5 ms` signing overhead per standard webhook envelope (1–4 KB).

5. **Tests (`test/unit/` & `test/security/`)**:
   - `test/unit/test_signer.py`: Known RFC HMAC-SHA256 test vectors across empty payloads, standard JSON envelopes, and multi-megabyte payloads; header injection assertions; `P99 <= 0.5 ms` timing check on standard envelopes; secret redaction check.
   - `test/unit/test_response_guard.py`: Exact `65,536`-byte boundary (`65,536` succeeds, `65,537` raises `ResponseBombError` and closes stream), `Content-Length > 65,536` fast-reject, chunked stream termination, and compressed gzip bomb wire-byte protection (verifying raw bytes are not auto-decompressed).
   - `test/unit/test_client_pool.py`: `keepalive_expiry <= 10.0s` enforcement, `max_connections >= 2500` wiring from `Settings`, `follow_redirects=False`, timeout configuration (including `ReadTimeout` on slowloris/stalled reads), `Host` header preservation, and `aclose()` lifecycle.
   - `test/security/test_redirect_and_bomb.py`: `301`/`302` redirect to `169.254.169.254` is not followed, and >64 KB streaming response is severed immediately without OOM.

6. **Documentation & Contract Synchronization**:
   - Update `.ai/doc-api.md` and `api/openapi/openapi.yaml` if any headers, failure reasons, or configuration contracts are refined.
   - Update `.ai/progress-tracker.md` upon Phase 2 completion.

## 3. Security & Verification Gates
- `make lint` (`ruff format --check .` and `ruff check .`)
- `make typecheck` (`mypy --strict internal api`)
- `make security` (`bandit -r internal api -ll`)
- CI Secured-Logging Audit compliance: never use `print()`, and never reference `hmac_secret`, `webhook_secret`, `signing_secret` (without `_ref`), `redis_password`, or `Authorization` inside any `logger.*(...)` call in `internal/` or `api/`.
- `make openapi-validate`
- `make test` (`pytest test/unit test/security -v`)
- At least 2 conventional git commits during Phase 2.
