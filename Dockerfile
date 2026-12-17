# syntax=docker/dockerfile:1.7
# Grandkeep Central — Cloud Run / VM Multi-Stage Pure-Rust Container
# Uses bookworm-slim (gnu + clang + mold) -> distroless/cc-debian12:nonroot to avoid aws-lc-sys musl friction
# while keeping image size ~20 MB, non-root, and zero-shell.

FROM rust:1.100.1-slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends clang mold cmake pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Cache dependency layer
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo ./.cargo
COPY src ./src

# Build lean Cloud Run profile (Firestore REST + /ws/worker + /transfer/*; excludes local-exec & redb)
RUN cargo build --release --locked --no-default-features --features store-firestore,worker-tunnel \
    && cp target/release/grandkeep-server /grandkeep-server

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

COPY --from=builder /grandkeep-server /usr/local/bin/grandkeep-server

ENV GRAND_PROFILE=cloud
ENV PORT=8080

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/grandkeep-server"]
