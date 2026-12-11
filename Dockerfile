FROM rust:1.97-alpine AS builder

WORKDIR /app

# Dependencies needed to compile Rust crates on Alpine.
RUN apk add --no-cache musl-dev

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --locked --release --bin proxydb-server \
	&& strip /app/target/release/proxydb-server

FROM debian:bookworm-slim AS runtime

WORKDIR /app

# Debian 12. Debian 10 (buster) stopped getting security fixes in 2024, so
# its OS findings could never close. The binary is static musl, so the base
# only matters for the healthcheck tool: lsof, because works-server's compose
# healthcheck runs `lsof -i :8443`. `apt-get upgrade` takes fixes published
# after the base image was cut.
RUN apt-get update \
	&& apt-get upgrade -y \
	&& apt-get install -y --no-install-recommends lsof \
	&& rm -rf /var/lib/apt/lists/*

# Create an unprivileged user.
RUN groupadd --system app \
	&& useradd --system --gid app --create-home --home-dir /app app

COPY --from=builder /app/target/release/proxydb-server /usr/local/bin/proxydb-server

# generate dir `app/data` for SQLite database files
RUN mkdir -p /app/data \
	&& chown -R app:app /app/data

# Mount TLS certificate/key material here (e.g. -v "$PWD/certs:/app/certs:ro")
# and point PROXYDB_TLS_CERT / PROXYDB_TLS_KEY / PROXYDB_TLS_CLIENT_CA at
# files under this path. The server requires mTLS and will not start
# without valid values for all three.
RUN mkdir -p /app/certs \
	&& chown -R app:app /app/certs

USER app

EXPOSE 8000
EXPOSE 9090

ENTRYPOINT ["/usr/local/bin/proxydb-server"]
