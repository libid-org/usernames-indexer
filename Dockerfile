# Production multi-stage build, two runtime images from one compile.
#
# Pick one with `--target`:
#   docker build --target indexer -t usernames-indexer .
#   docker build --target api     -t usernames-api     .

# === Builder ===
# Both base images are pinned by the digest of their multi-platform index, so
# the pin covers every architecture and a build reads the same bytes until
# Dependabot moves the digest. The builder's Rust is CI's `RUST_VERSION`, and
# both builds take `--locked`, so they compile exactly Cargo.lock.
#
# Pin the builder to bookworm so its glibc matches the bookworm-slim runtime
# below. A bare `-slim` tag floats to newer Debian, producing binaries that
# need a newer glibc than the runtime image carries.
FROM rust:1.97.1-slim-bookworm@sha256:2775a09d208ff0d7c1f50490c45b62db929e87ba1dcbc3f2132ac71a704bcdd3 AS builder

RUN apt-get update && apt-get install -y pkg-config && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# ── Layer 1: cache dependency compilation ────────────────────────────────────
# Manifests only: this layer is reused as long as the manifests and the lock
# are unchanged, even when sources change.
COPY Cargo.toml Cargo.lock ./
COPY crates/usernames-core/Cargo.toml crates/usernames-core/
COPY crates/usernames-fixtures/Cargo.toml crates/usernames-fixtures/
COPY bin/usernames-indexer/Cargo.toml bin/usernames-indexer/
COPY bin/usernames-api/Cargo.toml bin/usernames-api/
# Both builds name the binaries: the whole workspace would compile the test
# fixtures, and the test features they turn on, into the core both link.
RUN mkdir -p crates/usernames-core/src crates/usernames-fixtures/src bin/usernames-indexer/src bin/usernames-api/src \
    && touch crates/usernames-core/src/lib.rs crates/usernames-fixtures/src/lib.rs \
    && for b in usernames-indexer usernames-api; do \
         echo 'fn main() {}' > "bin/$b/src/main.rs"; \
         touch "bin/$b/src/lib.rs"; \
       done \
    && cargo build --locked --release -p usernames-indexer -p usernames-api \
    && rm -rf crates/usernames-core/src crates/usernames-fixtures/src bin/usernames-indexer/src bin/usernames-api/src

# ── Layer 2: the real build ──────────────────────────────────────────────────
# The migrations (sqlx::migrate!) and the statements under sql/ (include_str!)
# are embedded at compile time, so they are part of the source set, not a
# runtime asset.
COPY crates/usernames-core/src crates/usernames-core/src
COPY crates/usernames-core/migrations crates/usernames-core/migrations
COPY crates/usernames-core/sql crates/usernames-core/sql
COPY crates/usernames-fixtures/src crates/usernames-fixtures/src
COPY bin/usernames-indexer/src bin/usernames-indexer/src
COPY bin/usernames-api/src bin/usernames-api/src
RUN find crates bin -name '*.rs' -exec touch {} + \
    && cargo build --locked --release -p usernames-indexer -p usernames-api

# === Runtime base ===
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
# rustls (postgres TLS and HTTPS RPC alike) reads the system trust store.
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 usernames
USER usernames

# === The indexer ===
# Exposes no port: a stalled indexer exits and the supervisor restarts it.
FROM runtime AS indexer
COPY --from=builder /app/target/release/usernames-indexer /usr/local/bin/usernames-indexer
ENTRYPOINT ["/usr/local/bin/usernames-indexer"]

# === The read API ===
FROM runtime AS api
COPY --from=builder /app/target/release/usernames-api /usr/local/bin/usernames-api
# Inside a container the API must bind the container interface, not loopback.
ENV LISTEN_ADDR=0.0.0.0:8080
EXPOSE 8080
# Liveness: GET /health. Readiness for resolution: GET /v1/status; the resolve
# endpoints answer 503 until the first window lands.
ENTRYPOINT ["/usr/local/bin/usernames-api"]
