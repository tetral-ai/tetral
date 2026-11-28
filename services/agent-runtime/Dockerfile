FROM docker.io/library/rust:1.100.0-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126 AS build

WORKDIR /app/services/agent-runtime
COPY services/agent-runtime/Cargo.toml services/agent-runtime/Cargo.lock ./
COPY services/agent-runtime/bridge-method-policy.json services/agent-runtime/observability.json services/agent-runtime/routing-proxy.json ./
COPY services/agent-runtime/crates ./crates
COPY internal/rs-observability /app/internal/rs-observability
COPY internal/ts-observability/src/fields.json /app/internal/ts-observability/src/fields.json
COPY internal/sessionrpc/transport-bounds.json /app/internal/sessionrpc/transport-bounds.json
COPY services/gateway/packages/protocol/src/content-limits.json /app/services/gateway/packages/protocol/src/content-limits.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --locked --release --bin tetral-agent-runtime \
    && install -D -m 0755 target/release/tetral-agent-runtime /out/tetral-agent-runtime

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f

COPY --from=build /out/tetral-agent-runtime /usr/local/bin/tetral-agent-runtime
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/tetral-agent-runtime"]
