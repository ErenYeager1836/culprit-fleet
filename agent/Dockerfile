# culprit's lib.rs always includes its `gui` module on Linux (tray-icon
# with the gtk feature), and culprit has no Cargo feature to turn it off,
# so the build needs GTK3 headers even though the agent never uses the GUI.
FROM rust:1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgtk-3-dev pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgtk-3-0 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/target/release/culprit-fleet-agent /usr/local/bin/culprit-fleet-agent
ENTRYPOINT ["/usr/local/bin/culprit-fleet-agent"]
