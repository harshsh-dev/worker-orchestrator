# Multi-stage build of the orchestrator and the demo clients (one image, three binaries).
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin wo-server --bin demo-client --bin mongo-demo \
 && cp target/release/wo-server target/release/demo-client target/release/mongo-demo /usr/local/bin/

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 app
COPY --from=build /usr/local/bin/wo-server /usr/local/bin/demo-client /usr/local/bin/mongo-demo /usr/local/bin/
USER app
EXPOSE 8080
CMD ["wo-server"]
