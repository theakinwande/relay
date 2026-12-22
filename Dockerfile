# syntax=docker/dockerfile:1

# --- Build stage -----------------------------------------------------------
FROM golang:1.26-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relay-api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relay-worker ./cmd/worker && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relay-scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/relay-backup ./cmd/relay-backup

# --- Shared minimal non-root runtime --------------------------------------
FROM alpine:3.21 AS runtime-base

RUN addgroup -g 10001 -S relay && \
    adduser -u 10001 -S -G relay -H -s /sbin/nologin relay

WORKDIR /app
USER 10001:10001

# --- Worker ----------------------------------------------------------------
FROM runtime-base AS worker
COPY --from=builder --chown=10001:10001 /out/relay-worker /usr/local/bin/relay-worker
ENTRYPOINT ["/usr/local/bin/relay-worker"]

# --- Scheduler -------------------------------------------------------------
FROM runtime-base AS scheduler
COPY --from=builder --chown=10001:10001 /out/relay-scheduler /usr/local/bin/relay-scheduler
ENTRYPOINT ["/usr/local/bin/relay-scheduler"]

# --- Backup/restore one-shot CLI ------------------------------------------
# PostgreSQL 16 client tools must match the server major version.
FROM postgres:16-alpine AS backup
RUN addgroup -g 10001 -S relay && \
    adduser -u 10001 -S -G relay -H -s /sbin/nologin relay && \
    mkdir -p /backups && chown 10001:10001 /backups && chmod 0700 /backups
WORKDIR /app
COPY --from=builder --chown=10001:10001 /out/relay-backup /usr/local/bin/relay-backup
USER 10001:10001
VOLUME ["/backups"]
ENTRYPOINT ["/usr/local/bin/relay-backup"]

# --- API (default build target) -------------------------------------------
FROM runtime-base AS api
COPY --from=builder --chown=10001:10001 /out/relay-api /usr/local/bin/relay-api
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["wget", "-q", "-O", "/dev/null", "http://127.0.0.1:8080/healthz"]
ENTRYPOINT ["/usr/local/bin/relay-api"]
