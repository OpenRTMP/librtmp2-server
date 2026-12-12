# syntax=docker/dockerfile:1
# Build stage (musl via rust-musl-cross — same libc as Alpine runtime; multi-arch)
# Standalone (default `docker compose` context `.`):
#   docker build -t librtmp2-server .
# Monorepo (parent OpenRTMP with sibling librtmp2/):
#   docker build -f librtmp2-server/Dockerfile .
ARG TARGETARCH=amd64
FROM --platform=$BUILDPLATFORM ghcr.io/rust-cross/rust-musl-cross:${TARGETARCH}-musl AS builder

# Vendored OpenSSL is compiled for the musl target instead of linking the
# builder host's glibc OpenSSL. Perl and make are required by openssl-src.
# CMake is available for AWS-LC's native build.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        pkg-config perl make cmake ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

ARG LIBRTMP2_GIT=https://github.com/OpenRTMP/librtmp2.git
# Empty (default) = resolve librtmp2 normally via the crates.io `version`
# dependency in Cargo.toml. Set to a branch/tag/commit SHA to instead build
# against an unpublished librtmp2 git ref (monorepo/testing).
ARG LIBRTMP2_REF=

WORKDIR /build

# Monorepo context provides librtmp2/ + librtmp2-server/; otherwise clone.
COPY . /build/context/
RUN set -eu; \
    if [ -f /build/context/librtmp2-server/Cargo.toml ] && [ -f /build/context/librtmp2/Cargo.toml ]; then \
      mv /build/context/librtmp2 /build/librtmp2; \
      mv /build/context/librtmp2-server /build/librtmp2-server; \
    elif [ -f /build/context/Cargo.toml ] && grep -q 'name = "librtmp2-server"' /build/context/Cargo.toml; then \
      mv /build/context /build/librtmp2-server; \
      if [ -n "${LIBRTMP2_REF}" ]; then \
        git clone "${LIBRTMP2_GIT}" /build/librtmp2; \
        git -C /build/librtmp2 checkout --detach "${LIBRTMP2_REF}"; \
      fi; \
    else \
      echo "Unrecognized build context; expected OpenRTMP parent or librtmp2-server root" >&2; \
      exit 1; \
    fi

WORKDIR /build/librtmp2-server
# A sibling librtmp2 checkout (monorepo context or LIBRTMP2_REF) replaces the
# crates.io release: the dependency becomes a path dependency, so the checkout
# is used whatever its version. Without one the build must match the committed
# Cargo.lock.
RUN set -eu; \
    if [ -f /build/librtmp2/Cargo.toml ]; then \
      sed -i 's|^librtmp2 = { version = "[^"]*"|librtmp2 = { path = "../librtmp2"|' Cargo.toml; \
      grep -q '^librtmp2 = { path = "../librtmp2"' Cargo.toml; \
      cargo build --release --features cluster,vendored-openssl; \
    else \
      cargo build --locked --release --features cluster,vendored-openssl; \
    fi; \
    install -Dm755 target/*/release/librtmp2-server /build/out/librtmp2-server

ARG APP_VERSION=""
RUN version="$APP_VERSION" && \
    if [ -z "$version" ]; then \
        version="$(awk -F '"' '/^version = "/ { print $2; exit }' Cargo.toml)"; \
    fi && \
    test -n "$version" && \
    printf '%s\n' "$version" > /build/VERSION

# Runtime stage (Alpine — same musl libc as builder; no gcompat needed)
FROM alpine:3.25

# FFmpeg is used only by optional HLS, push-relay and transcoding outputs.
# Keeping it in the standard image makes those features work when enabled
# without a second image variant; recording and exec hooks do not depend on it.
RUN apk add --no-cache ca-certificates ffmpeg libgcc libstdc++ openssl wget \
    && adduser -D -H -s /sbin/nologin openrtmp \
    && mkdir -p /data \
    && chown openrtmp:openrtmp /data

COPY --from=builder /build/out/librtmp2-server /usr/local/bin/librtmp2-server
COPY --from=builder /build/librtmp2-server/.env.example /etc/librtmp2-server/.env
COPY --from=builder /build/VERSION /usr/local/share/openrtmp/VERSION
COPY --from=builder /build/librtmp2-server/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

ENV LRTMP2_DB=/data/server.db \
    OPENRTMP_VERSION_FILE=/usr/local/share/openrtmp/VERSION

WORKDIR /etc/librtmp2-server

USER openrtmp

# 1935 RTMP, 8080 HTTP; 1940/1941 cluster control/media (optional HA)
EXPOSE 1935 8080 1940 1941

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD wget -qO- http://localhost:8080/api/v1/health || exit 1

ENTRYPOINT ["entrypoint.sh"]
CMD ["librtmp2-server"]
