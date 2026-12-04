# Security Context - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

## Threat Model & Trust Boundaries

- **Untrusted Outbound Target URLs (SSRF & DNS Rebinding)**:
  - Webhook destination URLs are customer-supplied and untrusted. A malicious tenant could target internal VPC services, Kubernetes pod IPs, or the AWS EC2/EKS metadata endpoint (`169.254.169.254`), or use DNS rebinding (TOCTOU) / dual-stack A+AAAA records (`::ffff:169.254.169.254`) to bypass naive URL validation.
  - **Defense**: Pre-flight `aiodns` resolution validates **every** returned IP address against forbidden CIDRs (`ip_filter.py`), and `pinned_transport.py` dials the pre-validated IP directly via a custom `httpcore` socket factory while setting TLS SNI and the `Host` header to the target domain.
- **HTTP Redirect Trapping (`3xx`)**:
  - A malicious public server can return `301`/`302` pointing to `http://169.254.169.254/latest/meta-data/`.
  - **Defense**: `follow_redirects=False` is strictly enforced; any `3xx` response is classified as a terminal failure and routed to `webhook:delivery:dlq`.
- **Response Bombs & Slowloris Exhaustion**:
  - Malicious endpoints may stream infinite chunked bodies, >1 GB gzip bombs, or drip bytes slowly to exhaust memory or file descriptors.
  - **Defense**: `response_guard.py` enforces a hard `64 KB` (`65,536 bytes`) streaming cap and severs the TCP socket immediately if exceeded; `client_pool.py` enforces `keepalive_expiry <= 10s` and strict connect/read timeouts; `tenant_bucket.py` isolates per-tenant concurrency.
- **Cryptographic Authenticity**:
  - Every outbound webhook is signed with `HMAC-SHA256` (`X-Signature-256`, `X-Timestamp`, `X-Delivery-ID`) so downstream receivers can verify payload integrity and prevent replay attacks.

---

## Secured Logging Invariants

1. **Structured JSON Telemetry Only**:
   - All logs emitted as machine-parseable JSON containing correlation metadata (`trace_id`, `delivery_id`, `tenant_id`, `attempt`, `status_code`, `duration_ms`). Never use `print()`.
2. **Credentials, Signing Secrets & Header Redaction**:
   - HMAC signing secrets, `signing_secret_ref` resolved values, `Authorization` headers, Redis passwords, and internal DSNs MUST be redacted before logging.
   - Never log raw `webhook` payload bodies in production info/error logs when they may contain tenant PII/PHI; log `delivery_id`, `event_type`, and `payload_bytes` instead.
3. **Sanitized Audit & DLQ Records**:
   - DLQ records (`webhook:delivery:dlq`) and audit receipts (`rag-telemetry-audit-daemon`) must record sanitized failure categories (`ssrf_blocked`, `response_bomb_64kb`, `redirect_blocked_3xx`, `http_4xx_fatal`, `max_retries_exceeded`) without exposing internal pod paths or stack traces.

---

## Host, Network & Container Hardening (Defense-in-Depth)

1. **AWS IMDSv2 Hardening (ADR-005)**:
   - EC2/EKS worker nodes in the Egress DMZ node pool MUST enforce `HttpTokens=required` and `HttpPutResponseHopLimit=1` as defense-in-depth for IMDSv2 token responses. Because `HttpPutResponseHopLimit=1` does not itself drop metadata requests at the hypervisor boundary, explicit egress filtering blocking `169.254.169.254` (e.g., Kubernetes `NetworkPolicy` / host firewall) remains necessary.
2. **Kubernetes NetworkPolicy (`deployments/helm/templates/networkpolicy.yaml`)**:
   - **Ingress**: `Deny All` (except internal Prometheus scrape / kubelet probes on `:8080`).
   - **Egress**: Deny all pod-to-pod traffic and block all internal VPC CIDRs (`RFC 1918`: `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`) and `169.254.0.0/16` at the network interface layer. Permit egress solely to Redis 7.2, `rag-telemetry-audit-daemon`, cluster DNS (`:53`), and public internet via designated NAT Gateways.
3. **Distroless Non-Root Container (`deployments/docker/Dockerfile`)**:
   - Minimal multi-stage Python 3.12 distroless container running as `nonroot` (UID `65532`), `readOnlyRootFilesystem: true`, `capabilities: drop: ["ALL"]`, zero shell utilities.

---

## Git Commit Standards

- **Git Commit Frequency**: Commit code as you build. Every working session or phase must contain **at least two git commits**.
- **Conventional Commit Patterns**: All git commit messages must strictly adhere to the following prefixes:
  - `feat:` for new features 
  - `fix:` for bug fixes
  - `refactor:` for code refactoring
  - `docs:` for documentation updates
  - `tests:` for tests addition and modification
  - `chore:` for maintenance tasks and environment setup
