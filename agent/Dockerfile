# The agent depends on culprit (git dependency) as a library. culprit's
# lib.rs unconditionally includes its `gui` module on Linux, which pulls
# in tray-icon's "gtk" feature + the gtk crate -- so building this image
# genuinely needs GTK3 dev headers, even though the agent binary itself
# never touches the GUI code path. Documented here rather than silently
# worked around, since it's a real, slightly surprising consequence of
# depending on culprit's library crate as-is.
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
