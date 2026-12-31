# syntax=docker/dockerfile:1

# Matches gcr.io/distroless/cc-debian12 glibc (Debian 12 / Bookworm) and rust-toolchain.toml.
FROM rust:1.100.0-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY benches ./benches

# The release profile enables fat LTO and a single codegen unit.
RUN cargo build --release --locked --bin pinchline

FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /src/target/release/pinchline /usr/local/bin/pinchline

EXPOSE 8000 9090

ENTRYPOINT ["/usr/local/bin/pinchline"]
CMD ["--config", "/etc/pinchline/config.toml"]
