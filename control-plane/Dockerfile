FROM golang:1.22-bookworm AS builder
WORKDIR /build
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /control-plane ./cmd/control-plane

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /control-plane /usr/local/bin/control-plane
ENTRYPOINT ["/usr/local/bin/control-plane"]
