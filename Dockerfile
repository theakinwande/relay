# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# Base images and the Dockerfile frontend are pinned by multi-architecture
# manifest digest. To update one:
#   1. choose the intended tag/version (Go toolchain, Alpine runtime,
#      Dockerfile frontend, PostgreSQL client)
#   2. run: docker buildx imagetools inspect <image>:<tag> (for syntax, use
#      docker buildx imagetools inspect docker/dockerfile:1)
#   3. verify the digest, architecture coverage, and (for backup) PostgreSQL
#      client major version matches the supported server major version
#   4. replace only the digest above and rebuild all targets
# Runtime images are reproducible: SOURCE_DATE_EPOCH and the exporter's
# rewrite-timestamp=true option control image timestamps, and runtime packages
# are either fixed by the Alpine base digest or pinned to exact versions.
# Keep the backup image on PostgreSQL 16 client tools while servers run 16.
# Alpine 3.22 is the nearest supported line with the fixed BusyBox package;
# 3.21.10 is the latest 3.21 image but predates that security update.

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
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f AS runtime-base

# The pinned 3.22 base fixes the full runtime package set. Explicit pinned
# security upgrades below avoid an implicit `apk upgrade` while removing
# known fixable HIGH vulnerabilities; update both the base digest and these
# pins together when Alpine publishes newer packages.
RUN apk add --no-cache \
      busybox=1.37.0-r24 \
      busybox-binsh=1.37.0-r24 \
      ssl_client=1.37.0-r24 \
      libcrypto3=3.5.10-r0 \
      libssl3=3.5.10-r0 && \
    addgroup -g 10001 -S relay && \
    adduser -u 10001 -S -G relay -H -s /sbin/nologin relay && \
    sed -i -E 's/^(relay:[^:]*:)[0-9]+:/\10:/' /etc/shadow

# Declared after the package layer so release metadata changes do not
# invalidate it. These labels make the image's license and source explicit.
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
LABEL org.opencontainers.image.title="Relay" \
      org.opencontainers.image.description="Distributed job processing platform" \
      org.opencontainers.image.source="https://github.com/theakinwande/relay" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILD_DATE}"

WORKDIR /app
USER 10001:10001

# Apache-2.0 requires the license and notice to accompany distributions.
COPY LICENSE NOTICE /usr/share/licenses/relay/

# --- Worker ----------------------------------------------------------------
FROM runtime-base AS worker
COPY --from=builder --chown=10001:10001 /out/relay-worker /usr/local/bin/relay-worker
ENTRYPOINT ["/usr/local/bin/relay-worker"]

# --- Scheduler -------------------------------------------------------------
FROM runtime-base AS scheduler
COPY --from=builder --chown=10001:10001 /out/relay-scheduler /usr/local/bin/relay-scheduler
ENTRYPOINT ["/usr/local/bin/relay-scheduler"]

# --- Backup/restore one-shot CLI ------------------------------------------
# Client-only PostgreSQL 16 runtime: pg_dump/pg_restore without the server,
# its entrypoint, or gosu. Keep the client major version aligned with the
# supported server major version.
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f AS backup
# Every installed package (the direct client plus its complete dependency
# closure) is pinned to an exact version from the Alpine 3.22 repositories.
# There is no implicit apk upgrade: if a pinned version is withdrawn, the
# build fails instead of silently picking a different package set. Introduce
# security updates by deliberately updating these pins (and the base digest
# above) together, then rebuilding and scanning all targets.
RUN apk add --no-cache \
      postgresql16-client=16.16-r0 \
      postgresql-common=1.2-r2 \
      lz4-libs=1.10.0-r0 \
      libpq=17.12-r0 \
      ncurses-terminfo-base=6.5_p20250503-r0 \
      libncursesw=6.5_p20250503-r0 \
      readline=8.2.13-r1 \
      zstd-libs=1.6.0-r1 \
      busybox=1.37.0-r24 \
      busybox-binsh=1.37.0-r24 \
      ssl_client=1.37.0-r24 \
      libcrypto3=3.5.10-r0 \
      libssl3=3.5.10-r0 && \
    addgroup -g 10001 -S relay && \
    adduser -u 10001 -S -G relay -H -s /sbin/nologin relay && \
    sed -i -E 's/^(relay:[^:]*:)[0-9]+:/\10:/' /etc/shadow && \
    mkdir -p /backups && chown 10001:10001 /backups && chmod 0700 /backups

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
LABEL org.opencontainers.image.title="Relay backup" \
      org.opencontainers.image.description="Relay PostgreSQL backup, verification, and restore tool" \
      org.opencontainers.image.source="https://github.com/theakinwande/relay" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILD_DATE}"

WORKDIR /app
COPY --from=builder --chown=10001:10001 /out/relay-backup /usr/local/bin/relay-backup
COPY LICENSE NOTICE /usr/share/licenses/relay/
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
