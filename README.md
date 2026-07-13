# ProxyDB

ProxyDB is a small Rust service for managing SQLite-backed tenant databases through a network API. Each tenant maps to its own SQLite file under `./data`.

## What It Is

The server exposes a tarpc-based RPC interface over **mTLS-secured TCP** on port `8000`, plus a plain-HTTP health/metrics port on `9090`. It accepts a tenant ID and SQL, opens or reuses the matching SQLite database file, and executes the query against that tenant's database. Multiple statements can also be run atomically via `execute_batch`.

The repository includes:

- `src/lib.rs` — the shared RPC contract, error-message constants, and tenant ID validation, used by `src/main.rs` and unit-tested directly. This is **not** used by `sample/client/client.rs`, which intentionally stays a standalone, hand-duplicated reference client (see below).
- `src/main.rs` for the server binary
- `sample/client/client.rs` for a simple client example
- `tests/` for integration tests that spawn the server in-process
- `Dockerfile` for container builds
- `podman-compose.yml` is referenced by convention but not checked into this repo

## The RPC Contract

The server (`src/main.rs`) imports the contract from `src/lib.rs`. The sample client (`sample/client/client.rs`) keeps its own hand-copied definition, since it's meant to be a self-contained reference for a caller who doesn't have access to this repo's internals:

```rust
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<ResultSet, String>;
    async fn execute_batch(tenant_id: String, statements: Vec<String>) -> Result<BatchResult, String>;
}

pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

pub struct BatchResult {
    pub results: Vec<ResultSet>, // one per input statement, in order
}
```

- `tenant_id` selects (and lazily creates) the SQLite file at `./data/<tenant_id>.db`. It's validated against an allowlist (ASCII letters, digits, `_`, `-`, 1–128 chars) before it ever touches the filesystem — anything else is rejected with an `"Invalid Tenant ID: ..."` error.
- `sql` (or each entry in `statements`) is executed against that tenant's connection (WAL mode, cached across calls).
- `execute_query` runs a single statement in SQLite's default autocommit mode.
- `execute_batch` runs multiple statements atomically in one round-trip: all commit together via `BEGIN IMMEDIATE ... COMMIT`, or none do. If any statement fails, the whole batch is rolled back and the error identifies which statement failed. Access to a tenant's connection is serialized (per-tenant `Mutex`), so a batch can't be interleaved with other concurrent requests for the same tenant.
- On success, `ResultSet.columns` holds the column names and `ResultSet.rows` holds one `Vec<String>` per row, with every value already stringified (`NULL` becomes an empty string, blobs become `<blob:Nb>`).
- On failure, you get `Err(String)` with a stable prefix: `"DB Build Error: ..."`, `"DB Connect Error: ..."`, `"SQL Error: ..."`, `"Transaction Begin Error: ..."`, `"Transaction Commit Error: ..."`, `"Invalid Tenant ID: ..."`, or `"Validation Error: ..."` (batch statement-count limit).
- If you change this trait, update both `src/lib.rs` and `sample/client/client.rs` together — a mismatch between the two compiles fine (they're independent crates from tarpc's point of view) but breaks at runtime since the bincode wire format no longer lines up.

## Security: mTLS is required

The server has no reverse proxy or mesh in front of it by default, so it terminates TLS itself and requires a client certificate signed by a trusted CA for every connection — there is no plaintext or unauthenticated mode. Both the server and the sample client fail fast at startup if their TLS config is missing or invalid.

### Server environment variables

| Variable | Purpose |
|---|---|
| `PROXYDB_TLS_CERT` | Path to the server's certificate (PEM) |
| `PROXYDB_TLS_KEY` | Path to the server's private key (PEM) |
| `PROXYDB_TLS_CLIENT_CA` | Path to the CA certificate(s) (PEM) used to verify client certs |

### Client environment variables (`sample/client/client.rs`)

| Variable | Purpose |
|---|---|
| `PROXYDB_TLS_CLIENT_CERT` | Path to the client's certificate (PEM) |
| `PROXYDB_TLS_CLIENT_KEY` | Path to the client's private key (PEM) |
| `PROXYDB_TLS_SERVER_CA` | Path to the CA certificate(s) (PEM) used to verify the server's cert |
| `PROXYDB_TLS_SERVER_NAME` | Expected server name in the presented cert (default `localhost`) |

### Generating a local test CA/cert set

For local development or testing, a self-signed CA plus a server and client cert (each signed by that CA) is enough — for example with `openssl req -x509 ...` / `openssl x509 -req ... -CA ca.crt -CAkey ca.key`. **Do not reuse locally-generated test certs in production** — issue real certs from your organization's CA and put a rotation process behind `PROXYDB_TLS_CERT`/`PROXYDB_TLS_KEY` before deploying this for real.

## Reliability

- **Idle connection eviction**: cached tenant connections are dropped after `PROXYDB_IDLE_TIMEOUT_SECS` (default `1800`) of inactivity, checked every 60s. In-flight requests are unaffected.
- **Graceful shutdown**: on `SIGTERM`/`SIGINT`, the server stops accepting new connections, lets in-flight requests finish, runs a final `PRAGMA wal_checkpoint(TRUNCATE)` on every cached tenant connection, then exits.

## Observability

- Structured logging via `tracing`, controlled by the standard `RUST_LOG` env var (e.g. `RUST_LOG=proxydb_server=info,warn`). Request spans carry `tenant_id`; raw SQL text is not logged by default.
- A plain-HTTP server on `PROXYDB_METRICS_ADDR` (default `0.0.0.0:9090`) exposes:
  - `GET /healthz` — liveness.
  - `GET /readyz` — readiness (200 once the mTLS listener is up; flips back during shutdown).
  - `GET /metrics` — Prometheus exposition (`proxydb_requests_total`, `proxydb_request_duration_seconds`, `proxydb_cached_connections`, `proxydb_connections_evicted_total`). Metrics are **not** labeled by `tenant_id` (unbounded cardinality) — use log fields for per-tenant visibility instead.

## How To Use It

### Build and run locally

```bash
cargo build --release --bin proxydb-server
PROXYDB_TLS_CERT=./certs/server.crt \
PROXYDB_TLS_KEY=./certs/server.key \
PROXYDB_TLS_CLIENT_CA=./certs/ca.crt \
./target/release/proxydb-server
```

The server binds `0.0.0.0:8000` (mTLS) and `0.0.0.0:9090` (health/metrics), and uses `./data` for tenant database files (created automatically on startup).

### Run with Podman

Build the image:

```bash
podman build -t proxydb-server -f Dockerfile .
```

Run the container, mounting both the data directory and your TLS cert material:

```bash
podman run --rm -p 8000:8000 -p 9090:9090 \
  -v "$PWD/data:/app/data" \
  -v "$PWD/certs:/app/certs:ro" \
  -e PROXYDB_TLS_CERT=/app/certs/server.crt \
  -e PROXYDB_TLS_KEY=/app/certs/server.key \
  -e PROXYDB_TLS_CLIENT_CA=/app/certs/ca.crt \
  proxydb-server
```

### Run with podman-compose

```bash
podman-compose -f podman-compose.yml up --build
```

This uses the local Dockerfile, publishes ports `8000` and `9090`, and mounts `./data` into the container so database files persist across restarts.

### Client example

Build and run the bundled sample/load client against a running server:

```bash
cargo build --release --bin proxydb-client
PROXYDB_TLS_CLIENT_CERT=./certs/client.crt \
PROXYDB_TLS_CLIENT_KEY=./certs/client.key \
PROXYDB_TLS_SERVER_CA=./certs/ca.crt \
./target/release/proxydb-client
```

It connects to `127.0.0.1:8000` for a hardcoded tenant (`tenant_beta`) and:

1. Sends `CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, role TEXT);`.
2. Runs an `execute_batch` example: three `INSERT`s committed atomically in one round-trip.
3. Runs a second `execute_batch` example with a deliberately invalid second statement, demonstrating that the whole batch (including the otherwise-valid first statement) is rolled back.
4. Spawns two concurrent tasks sharing cloned client handles — one runs 1000 `INSERT` calls via `execute_query`, the other runs 1000 `SELECT * FROM users;` calls — to demonstrate the server handling concurrent reads/writes against the same tenant connection.

This is a working example of the wire protocol, not a test suite: failures are printed via `eprintln!` rather than asserted. Use `run_query`/`run_batch` in `sample/client/client.rs` as templates for writing your own client.

### Running tests

```bash
cargo test
```

`tests/` spawns the server logic in-process against a temporary data directory and asserts on basic query round-trips, tenant ID rejection, and batch atomicity (a failing statement rolls back the whole batch, including earlier statements that would otherwise have succeeded). `src/lib.rs` also has unit tests for `validate_tenant_id`.

## Contributing

1. Keep changes small and focused.
2. Update the README when the runtime, ports, storage layout, or env vars change.
3. Prefer Podman-friendly container instructions, since Podman is the supported local container workflow here.
4. Run `cargo build --release --bin proxydb-server --bin proxydb-client`, `cargo test`, or `podman build -f Dockerfile .` before opening a change that affects runtime behavior.

If you add new commands or data flow, include a short example in `sample/client/client.rs` or add a note here so the usage stays discoverable.

## License

Private. All rights reserved unless the repository owner states otherwise.
