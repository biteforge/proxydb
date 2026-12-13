FROM rust:1.97-alpine AS builder

WORKDIR /app

# Dependencies needed to compile Rust crates on Alpine.
RUN apk add --no-cache musl-dev

COPY Cargo.toml Cargo.lock ./
COPY src ./src

# The lite image (lean-runtime D8), SQLite only:
#   docker build --build-arg CARGO_FEATURES="--no-default-features --features server" -t proxydb:lite .
ARG CARGO_FEATURES=""
RUN cargo build --locked --release --bin proxydb-server $CARGO_FEATURES \
	&& strip /app/target/release/proxydb-server

# The runtime image has no shell or tools to create directories, so make
# them here, owned by uid 999. That is the uid production's data directory
# is chowned to (works-server deployment/docker-compose.production.yaml).
# data/ holds a .keep: a fresh named volume copies the image's ownership
# only from a non-empty directory.
RUN mkdir -p /rootfs/app/data /rootfs/app/certs \
	&& touch /rootfs/app/data/.keep \
	&& chown -R 999:999 /rootfs/app

# The binary is static musl and loads no system library, so the runtime is
# distroless/static: no shell, no package manager, CA certificates and
# timezone data only. Health is `proxydb-server --healthcheck`, which asks
# the metrics listener's /readyz, because there is no bash for /dev/tcp.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS runtime

COPY --from=builder /rootfs/app /app
COPY --from=builder /app/target/release/proxydb-server /usr/local/bin/proxydb-server

WORKDIR /app

# Mount TLS certificate/key material at /app/certs (e.g.
# -v "$PWD/certs:/app/certs:ro") and point PROXYDB_TLS_CERT / PROXYDB_TLS_KEY /
# PROXYDB_TLS_CLIENT_CA at files under it. The server requires mTLS and will
# not start without valid values for all three.
USER 999:999

# 8443: the RPC port (mTLS). 9090: metrics.
EXPOSE 8443
EXPOSE 9090

HEALTHCHECK --interval=10s --timeout=3s --retries=15 CMD ["/usr/local/bin/proxydb-server", "--healthcheck"]

ENTRYPOINT ["/usr/local/bin/proxydb-server"]
