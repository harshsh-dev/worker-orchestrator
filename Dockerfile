# Multi-stage build of the orchestrator and the demo clients (one image, three binaries).
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin wo-server --bin demo-client --bin mongo-demo \
 && cp target/release/wo-server target/release/demo-client target/release/mongo-demo /usr/local/bin/

# Only the C library and certificates: no shell or packages to keep patched. Runs as non-root.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /usr/local/bin/wo-server /usr/local/bin/demo-client /usr/local/bin/mongo-demo /usr/local/bin/
EXPOSE 8080
CMD ["wo-server"]
