FROM rust:1.96-alpine3.21 AS builder

WORKDIR /app

# Dependencies needed to compile Rust crates on Alpine.
RUN apk add --no-cache musl-dev

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --locked --release --bin proxydb-server \
	&& strip /app/target/release/proxydb-server

FROM debian:buster-slim AS runtime

WORKDIR /app

RUN sed -i 's/deb.debian.org/archive.debian.org/g' /etc/debian/lists/* 2>/dev/null || true && \
    sed -i 's/security.debian.org/archive.debian.org/g' /etc/debian/lists/* 2>/dev/null || true && \
    sed -i 's/deb.debian.org/archive.debian.org/g' /etc/apt/sources.list && \
    sed -i 's/security.debian.org/archive.debian.org/g' /etc/apt/sources.list && \
    sed -i '/buster-updates/d' /etc/apt/sources.list && \
    apt-get update && \
    apt-get install -y --no-install-recommends lsof && \
    rm -rf /var/lib/apt/lists/*


# Create an unprivileged user without depending on retired buster package repos.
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
