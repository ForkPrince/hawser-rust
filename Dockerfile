# syntax=docker/dockerfile:1.4
# =============================================================================
# Hawser Docker Image - Rust build, Wolfi runtime (same contract as Go image)
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: Rust builder
# -----------------------------------------------------------------------------
FROM rust:1-bookworm AS builder

WORKDIR /src

# Cache dependencies first with a dummy crate. The dummy sources MUST be
# removed before the real build: COPY preserves the checkout mtimes of
# the real sources, which are older than the dummy build artifacts, so
# Cargo otherwise considers the dummy `fn main() {}` binary fresh and
# ships it (container exits 0 immediately, no logs).
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs && echo '' > src/lib.rs \
    && cargo build --release --locked 2>/dev/null || true \
    && rm -rf src target/release/hawser target/release/deps/libhawser* \
       target/release/deps/hawser-* target/release/.fingerprint/hawser-*

COPY . .
ARG HAWSER_VERSION=dev
ARG HAWSER_COMMIT=unknown
ENV HAWSER_VERSION=${HAWSER_VERSION} HAWSER_COMMIT=${HAWSER_COMMIT}
# Touch the crate roots so Cargo cannot reuse any stale fingerprint, then
# smoke-check the binary so a dummy/empty build fails the image build
# instead of shipping.
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --locked \
    && cp target/release/hawser /hawser \
    && /hawser --version | grep -q '^hawser version '

# -----------------------------------------------------------------------------
# Stage 2: OS Generator (Alpine + apko tool) - identical to the Go image
# -----------------------------------------------------------------------------
FROM alpine:3.21 AS os-builder

ARG TARGETARCH

WORKDIR /work

ARG APKO_VERSION=0.30.34
RUN apk add --no-cache curl \
    && ARCH=$([ "$TARGETARCH" = "arm64" ] && echo "arm64" || echo "amd64") \
    && curl -sL "https://github.com/chainguard-dev/apko/releases/download/v${APKO_VERSION}/apko_${APKO_VERSION}_linux_${ARCH}.tar.gz" \
       | tar -xz --strip-components=1 -C /usr/local/bin \
    && chmod +x /usr/local/bin/apko

RUN APKO_ARCH=$([ "$TARGETARCH" = "arm64" ] && echo "aarch64" || echo "x86_64") \
    && printf '%s\n' \
    "contents:" \
    "  repositories:" \
    "    - https://packages.wolfi.dev/os" \
    "  keyring:" \
    "    - https://packages.wolfi.dev/os/wolfi-signing.rsa.pub" \
    "  packages:" \
    "    - wolfi-base" \
    "    - ca-certificates" \
    "    - busybox" \
    "    - docker-cli" \
    "    - docker-compose=5.5.0-r5" \
    "    - docker-cli-buildx" \
    "    - git" \
    "    - wget" \
    "entrypoint:" \
    "  command: /bin/sh -l" \
    "archs:" \
    "  - ${APKO_ARCH}" \
    > apko.yaml

RUN apko build apko.yaml hawser-base:latest output.tar \
    && mkdir -p rootfs \
    && tar -xf output.tar \
    && LAYER=$(tar -tf output.tar | grep '.tar.gz$' | head -1) \
    && tar -xzf "$LAYER" -C rootfs

# -----------------------------------------------------------------------------
# Stage 3: Final Image (Scratch + Custom Wolfi OS)
# -----------------------------------------------------------------------------
FROM scratch

COPY --from=os-builder /work/rootfs/ /

WORKDIR /app

ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    PORT=2376 \
    DOCKER_SOCKET=/var/run/docker.sock \
    STACKS_DIR=/data/stacks \
    HEARTBEAT_INTERVAL=30 \
    REQUEST_TIMEOUT=30 \
    RECONNECT_DELAY=1 \
    MAX_RECONNECT_DELAY=60

RUN mkdir -p /usr/libexec/docker/cli-plugins \
    && ln -sf /usr/bin/docker-compose /usr/libexec/docker/cli-plugins/docker-compose \
    && mkdir -p /data/stacks

VOLUME /data/stacks

COPY --from=builder /hawser /usr/local/bin/hawser
RUN chmod +x /usr/local/bin/hawser

EXPOSE 2376

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD if [ -n "$TLS_CERT" ]; then wget -q --spider --no-check-certificate https://localhost:${PORT}/_hawser/health; else wget -q --spider http://localhost:${PORT}/_hawser/health; fi || exit 1

# Run as root to access Docker socket (can be changed with --user flag)
ENTRYPOINT ["/usr/local/bin/hawser"]
