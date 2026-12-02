# syntax=docker/dockerfile:1.7

FROM python:3.12-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /build

RUN python -m venv /opt/venv

COPY pyproject.toml README.md ./
COPY api/ ./api/
COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN touch cmd/__init__.py \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venv/bin/pip install --no-cache-dir .


FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY api/ ./api/
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Create non-root UID/GID 65532, set ownership, and strip shells/package managers
# so the runtime image contains zero shell utilities.
RUN touch /app/cmd/__init__.py \
    && groupadd --gid 65532 nonroot \
    && useradd --uid 65532 --gid 65532 --shell /usr/sbin/nologin --no-create-home nonroot \
    && chown -R 65532:65532 /app /opt/venv \
    && rm -rf /var/lib/apt/lists/* \
        /usr/bin/apt* /usr/bin/dpkg* \
        /bin/sh /bin/bash /bin/dash \
        /usr/bin/sh /usr/bin/bash /usr/bin/dash

USER 65532:65532

EXPOSE 8080

ENTRYPOINT ["/opt/venv/bin/python", "-m", "cmd.worker.main"]
