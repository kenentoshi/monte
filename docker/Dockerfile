# Multi-stage build for the local Docker Compose live sandbox
# (public market-data recorders + LiveViewer).
FROM rust:1.95-bookworm AS builder

WORKDIR /workspace

# Copy workspace manifests and crates.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --locked \
    -p monte-market-data-recorder \
        --bin coinbase_recorder \
        --bin hyperliquid_recorder \
        --bin kuru2_recorder \
        --bin lighter_recorder \
        --bin kraken_recorder \
        --bin kraken_futures_recorder \
    -p monte-live-viewer --bin live_viewer

FROM debian:bookworm-slim AS runtime

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

COPY --from=builder /workspace/target/release/coinbase_recorder /usr/local/bin/coinbase_recorder
COPY --from=builder /workspace/target/release/hyperliquid_recorder /usr/local/bin/hyperliquid_recorder
COPY --from=builder /workspace/target/release/kuru2_recorder /usr/local/bin/kuru2_recorder
COPY --from=builder /workspace/target/release/lighter_recorder /usr/local/bin/lighter_recorder
COPY --from=builder /workspace/target/release/kraken_recorder /usr/local/bin/kraken_recorder
COPY --from=builder /workspace/target/release/kraken_futures_recorder /usr/local/bin/kraken_futures_recorder
COPY --from=builder /workspace/target/release/live_viewer /usr/local/bin/live_viewer

RUN mkdir -p /data/market_data
WORKDIR /data
