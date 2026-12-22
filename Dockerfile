# syntax=docker/dockerfile:1

# Base images are pinned by multi-architecture manifest digest. To update one:
#   1. choose the intended tag (Go toolchain, Alpine runtime, PostgreSQL client)
#   2. run: docker buildx imagetools inspect <image>:<tag>
#   3. verify the digest, architecture coverage, and (for backup) PostgreSQL
#      client major version matches the supported server major version
#   4. replace only the digest below and rebuild all targets
# Keep the backup image on PostgreSQL 16 client tools while servers run 16.

# --- Build stage -----------------------------------------------------------
FROM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# Release metadata is injected by the linker. Defaults keep plain builds
# deterministic and independent of Git or the local clock. Declared after the
# dependency download so changing metadata does not invalidate that layer.
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

RUN --mount=type=cache,target=/root/.cache/go-build \
    ldflags="-s -w \
      -X github.com/theakinwande/relay/internal/version.Version=${VERSION} \
      -X github.com/theakinwande/relay/internal/version.Commit=${COMMIT} \
      -X github.com/theakinwande/relay/internal/version.BuildDate=${BUILD_DATE}" && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="$ldflags" -o /out/relay-api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="$ldflags" -o /out/relay-worker ./cmd/worker && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="$ldflags" -o /out/relay-scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="$ldflags" -o /out/relay-backup ./cmd/relay-backup

# --- Shared minimal non-root runtime --------------------------------------
FROM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab AS runtime-base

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
FROM postgres:16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93 AS backup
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
