# RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

Horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ microservice that consumes outbound webhook tasks from Redis Streams, enforces socket-level SSRF IP pinning via `aiodns` and `httpcore`, signs payloads with HMAC-SHA256, and caps downstream responses at 64 KB, with non-blocking delayed retries via Redis Sorted Sets planned.
