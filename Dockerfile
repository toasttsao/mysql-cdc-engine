# ---- Build stage ----
FROM rust:1-slim-bookworm AS builder
WORKDIR /build

# Straightforward build (no dummy-crate dependency-cache trick — it produced
# stale empty-main binaries). Cargo registry downloads are cached via a BuildKit
# cache mount; the target dir is rebuilt from the copied sources each time so the
# app crate is never stale.
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release

# ---- Runtime stage ----
FROM debian:bookworm-slim
WORKDIR /app

COPY --from=builder /build/target/release/mysql-cdc-engine .

# Config is mounted at runtime (see docker-compose.yml).
# Copy config.example.toml to config.toml and edit it.

# Data dir for checkpoint + output
VOLUME ["/app/data"]

CMD ["./mysql-cdc-engine", "config.toml"]