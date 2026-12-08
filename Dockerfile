# Multi-stage Dockerfile for high-performance io_uring Redis replacement (rudis)
# Stage 1: Build
# Keep in sync with rust-toolchain.toml.
FROM rust:1.99-bookworm AS builder

WORKDIR /usr/src/rudis

# Pre-install native build dependencies (libclang, pkg-config, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    libssl-dev \
    llvm-dev \
    libclang-dev \
    clang \
    cmake \
    && rm -rf /var/lib/apt/lists/*

# Copy dependency manifests and vendored crates for cache optimization
COPY Cargo.toml Cargo.lock build.rs ./
COPY vendor ./vendor

# Copy source code
COPY src ./src

# Build the shipped binary with the fat-LTO `dist` profile (see Cargo.toml)
RUN cargo build --profile dist --bin rudis

# Stage 2: Runtime
FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="rudis" \
      org.opencontainers.image.description="Thread-per-core Redis-compatible in-memory data store built on Linux io_uring" \
      org.opencontainers.image.version="0.1.0" \
      org.opencontainers.image.source="https://github.com/warrenzhu25/rudis"

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Fixed UID/GID 1000 matches deploy/k8s/statefulset.yaml and deploy/helm/rudis
RUN groupadd -g 1000 -r rudis && useradd -u 1000 -r -g rudis -d /var/lib/rudis -m -s /sbin/nologin rudis

# Copy binary from builder
COPY --from=builder /usr/src/rudis/target/dist/rudis /usr/local/bin/rudis

# Create data directory
RUN mkdir -p /var/lib/rudis && chown -R rudis:rudis /var/lib/rudis
VOLUME ["/var/lib/rudis"]

WORKDIR /var/lib/rudis
USER 1000:1000

# Expose default Redis (6379), TLS (6380), Kafka (9092), and Prometheus/health (9121) ports
EXPOSE 6379 6380 9092 9121

# Prefer native /healthz HTTP probe on localhost:9121 (works with requirepass and
# during RDB/AOF loading); fall back to RESP PING if --metrics-port is disabled.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["bash", "-c", "if exec 3<>/dev/tcp/127.0.0.1/9121 2>/dev/null; then printf 'GET /healthz HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && head -n 1 <&3 | grep -q ' 200 '; else exec 3<>/dev/tcp/127.0.0.1/6379 && printf '*1\\r\\n$4\\r\\nPING\\r\\n' >&3 && head -n 1 <&3 | grep -q '^\\(+PONG\\|-NOAUTH\\|-LOADING\\)'; fi"]

ENTRYPOINT ["/usr/local/bin/rudis"]
# Like the official redis image: protected mode would refuse every client
# arriving over the container network, so it is disabled here. Set a password
# (requirepass) before publishing the port beyond a trusted network.
CMD ["--port", "6379", "--aof", "true", "--aof-dir", "/var/lib/rudis", "--protected-mode", "no", "--metrics-port", "9121", "--metrics-bind", "0.0.0.0"]
