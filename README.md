# ProxyDB

ProxyDB is a small Rust service for managing SQLite-backed tenant databases through a network API. Each tenant maps to its own SQLite file under `./data`.

## What It Is

The server exposes a tarpc-based RPC interface over **mTLS-secured TCP** on port `8000`, plus a plain-HTTP health/metrics port on `9090`. It accepts a tenant ID and SQL, opens or reuses the matching SQLite database file, and executes the query against that tenant's database. Multiple statements can also be run atomically via `execute_batch`, and a caller can hold an **interactive transaction** open across several round-trips via `begin_transaction`/`tx_query`/`tx_execute`/`commit_transaction`/`rollback_transaction` — the only way to read a row and branch on it before deciding the next statement.

The repository includes:

- `src/lib.rs` — the shared RPC contract, error-message constants, and tenant ID validation, used by `src/main.rs` and unit-tested directly. This is **not** used by `sample/client/client.rs`, which intentionally stays a standalone, hand-duplicated reference client (see below).
- `src/client.rs` (`proxydb::client`) — an sqlx-flavored ergonomic client library (`ProxyClient`/`Transaction`/`Row`) built on top of the tarpc-generated `DatabaseProxyClient`. See "Client library" below.
- `src/main.rs` for the server binary
- `sample/client/client.rs` for a simple client example
- `sample/client/transaction_example.rs` for a worked example of `proxydb::client`'s `begin()`/`commit()`/`rollback()`
- `tests/` for integration tests that spawn the server in-process
- `Dockerfile` for container builds
- `podman-compose.yml` is referenced by convention but not checked into this repo

## The RPC Contract

The server (`src/main.rs`) imports the contract from `src/lib.rs`. The sample client (`sample/client/client.rs`) keeps its own hand-copied definition, since it's meant to be a self-contained reference for a caller who doesn't have access to this repo's internals:

```rust
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String, params: Vec<ProxyValue>) -> Result<ResultSet, String>;
    async fn execute_batch(tenant_id: String, statements: Vec<(String, Vec<ProxyValue>)>) -> Result<BatchResult, String>;
    async fn execute(tenant_id: String, sql: String, params: Vec<ProxyValue>) -> Result<ExecuteResult, String>;
    async fn begin_transaction(tenant_id: String) -> Result<String, String>; // -> tx_id
    async fn tx_query(tx_id: String, sql: String, params: Vec<ProxyValue>) -> Result<ResultSet, String>;
    async fn tx_execute(tx_id: String, sql: String, params: Vec<ProxyValue>) -> Result<ExecuteResult, String>;
    async fn commit_transaction(tx_id: String) -> Result<(), String>;
    async fn rollback_transaction(tx_id: String) -> Result<(), String>;
    async fn execute_script(tenant_id: String, sql: String) -> Result<(), String>;
}

// Shared by bind parameters (in) and result-set cells (out) — mirrors
// `libsql::Value` 1:1, so NULL, ints, floats, text and blobs all round-trip
// as their real SQLite type instead of getting stringified.
pub enum ProxyValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<ProxyValue>>,
}

pub struct BatchResult {
    pub results: Vec<ResultSet>, // one per input statement, in order
}

pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}
```

- `tenant_id` selects (and lazily creates) the SQLite file at `./data/<tenant_id>.db`. It's validated against an allowlist (ASCII letters, digits, `_`, `-`, 1–128 chars) before it ever touches the filesystem — anything else is rejected with an `"Invalid Tenant ID: ..."` error.
- `sql` (or each entry in `statements`) is executed against that tenant's connection (WAL mode, cached across calls), with `?`-style positional placeholders bound from the accompanying `params: Vec<ProxyValue>` slice (empty for a param-free statement) — always prefer binding a value over interpolating it into the SQL string.
- `execute_query` runs a single statement in SQLite's default autocommit mode, returning rows.
- `execute` is the same as `execute_query` but for mutating statements: it returns `ExecuteResult { rows_affected, last_insert_rowid }` instead of rows.
- `execute_batch` runs multiple `(sql, params)` statements atomically in one round-trip: all commit together via `BEGIN IMMEDIATE ... COMMIT`, or none do. If any statement fails, the whole batch is rolled back and the error identifies which statement failed. Use this when every statement is known up front.
- `execute_script` runs a raw multi-statement SQL blob (e.g. a whole migration file) in one call, letting the server's underlying engine split it itself — unlike `execute_batch`, which takes a pre-split list of individual statements and wraps them in an explicit transaction. `execute_script` isn't itself transactional: whether its statements are atomic depends on any `BEGIN`/`COMMIT` the blob contains.
- `begin_transaction`/`tx_query`/`tx_execute`/`commit_transaction`/`rollback_transaction` give an **interactive transaction**: `begin_transaction` opens a transaction on the tenant's connection and returns a `tx_id`, which the caller then passes to as many `tx_query`/`tx_execute` calls as it wants — reading a row and deciding the next statement based on it — before ending the transaction with `commit_transaction` or `rollback_transaction`. Use this instead of `execute_batch` when the statements to run aren't all known up front.
  - **Locking tradeoff**: an open transaction holds the tenant's connection lock server-side for its entire lifetime, so it blocks every other request for that tenant — `execute_query`, `execute_batch`, `execute`, and other `begin_transaction` calls all queue behind it until it ends. Keep transactions short.
  - **Abandoned transactions**: if a caller never calls `commit_transaction`/`rollback_transaction` (crash, forgotten call, dropped connection), the server force-rolls it back after `PROXYDB_TX_TIMEOUT_SECS` of inactivity (default `30`) so it can't wedge a tenant forever. An unknown or already-finished `tx_id` returns `"Transaction Not Found: ..."`.
- Access to a tenant's connection is serialized (per-tenant `Mutex`), so a batch or transaction can't be interleaved with other concurrent requests for the same tenant — but different tenants are fully independent and never block each other.
- On success, `ResultSet.columns` holds the column names and `ResultSet.rows` holds one `Vec<ProxyValue>` per row — real typed values, so `NULL` and an empty string are distinguishable and ints/floats/text/blobs keep their SQLite type across the wire (no more stringify-everything; blobs carry their actual bytes, not a `<blob:Nb>` placeholder).
- On failure, you get `Err(String)` with a stable prefix: `"DB Build Error: ..."`, `"DB Connect Error: ..."`, `"SQL Error: ..."`, `"Transaction Begin Error: ..."`, `"Transaction Commit Error: ..."`, `"Transaction Rollback Error: ..."`, `"Transaction Not Found: ..."`, `"Invalid Tenant ID: ..."`, or `"Validation Error: ..."` (batch statement-count limit).
- If you change this trait, update both `src/lib.rs` and `sample/client/client.rs` together — a mismatch between the two compiles fine (they're independent crates from tarpc's point of view) but breaks at runtime since the bincode wire format no longer lines up. New methods must be **appended**, never inserted in the middle: tarpc derives each method's wire discriminant from its position in the trait.

## Client library

`proxydb::client` wraps the raw `DatabaseProxyClient` with an sqlx-flavored API, bound to one tenant. Every operation takes a `params: &[ProxyValue]` bind-parameter slice (`&[]` for a param-free statement). `proxydb::client::connect_mtls` opens the mTLS connection itself (cert loading, handshake, framing) so callers don't have to hand-roll it — see `sample/client/transaction_example.rs` for a full example:

```rust
let tls_config = proxydb::client::TlsConfig {
    client_cert_path: "...".into(),
    client_key_path: "...".into(),
    server_ca_path: "...".into(),
    server_name: "localhost".into(),
};
let raw_client = proxydb::client::connect_mtls(server_addr, &tls_config).await?;
let client = proxydb::client::ProxyClient::new(raw_client, "tenant_id");

client.query(sql, &[]).await?;   // raw ResultSet
client.select(sql, &[]).await?;  // Vec<Row>
client.get(sql, &[]).await?;     // Option<Row> (first row)
client.execute(
    "INSERT INTO accounts (name, balance) VALUES (?, ?);",
    &[ProxyValue::from("alice"), ProxyValue::from(100i64)],
).await?; // ExecuteResult
client.execute_script(schema_sql).await?; // whole multi-statement blob, e.g. a migration file

let tx = client.begin().await?;
let row = tx.get("SELECT balance FROM accounts WHERE id = ?;", &[ProxyValue::from(1i64)]).await?;
// ...branch on `row`, then...
tx.execute("UPDATE accounts SET balance = balance - 10 WHERE id = ?;", &[ProxyValue::from(1i64)]).await?;
tx.commit().await?; // or tx.rollback().await?
```

`Row::get(column)`/`Row::column(index)` read a `&ProxyValue` out of a row by name or position (use its `as_i64()`/`as_f64()`/`as_text()`/`as_blob()`/`is_null()` accessors to unwrap the concrete type) — there's no generic `FromRow`/typed deserialization beyond `ProxyValue` itself (that's sqlx's derive-macro territory, out of scope here). `Transaction` mirrors `ProxyClient`'s `query`/`select`/`get`/`execute` methods but runs them inside the open transaction via `tx_query`/`tx_execute`; `commit`/`rollback` consume the `Transaction` by value. See `sample/client/transaction_example.rs` for a full worked example, including the locking tradeoff described above.

A long-running service should use `proxydb::client::Connection` instead of `connect_mtls`: it redials after a proxydb restart, and `ProxyClient::on(&connection, tenant)` binds to it. `Connection::connect_pool(addr, &tls, k)` keeps `k` channels and sends each call to the least busy one, so one large result doesn't hold up every other call (worth it on a multi-core host).

For an atomic batch that must not apply twice, `client.batch_keyed(statements)` records a commit key in the batch's own transaction. If the answer is lost with the channel, it asks proxydb whether the batch committed, and returns `KeyedBatch::CommittedResultsLost` or an error saying it did not (then it is safe to send again).

## Cargo features

- `server` (**on by default**) — the `ProxyServer` implementation and its dependencies (`libsql-rusqlite`, `dashmap`, `axum`, `uuid`, `metrics`, `metrics-exporter-prometheus`). Needed to build `proxydb-server` (and this repo's own binaries/tests).
- `postgres` (**on by default**) — the Postgres engine, its registry, engine moves and `proxydb-migrate`. Build without it (`--no-default-features --features server`) for the lite, SQLite-only server.
- `mimalloc` (off) — mimalloc as the server's allocator.
- A client-only consumer (e.g. `books-core`, over a git dependency) should depend on this crate with `default-features = false`: it gets the `DatabaseProxy` trait, the `ProxyValue`/`ResultSet`/`BatchResult`/`ExecuteResult` wire types, the error-prefix constants, `validate_tenant_id`, and the `proxydb::client` ergonomic wrapper — without pulling in the server's dependency tree at all.

## Security: mTLS is required

The server has no reverse proxy or mesh in front of it by default, so it terminates TLS itself and requires a client certificate signed by a trusted CA for every connection — there is no plaintext or unauthenticated mode. Both the server and the sample client fail fast at startup if their TLS config is missing or invalid.

### Server environment variables

| Variable | Purpose |
|---|---|
| `PROXYDB_TLS_CERT` | Path to the server's certificate (PEM) |
| `PROXYDB_TLS_KEY` | Path to the server's private key (PEM) |
| `PROXYDB_TLS_CLIENT_CA` | Path to the CA certificate(s) (PEM) used to verify client certs |
| `PROXYDB_TX_TIMEOUT_SECS` | How long an interactive transaction can sit idle before the server force-rolls it back (default `30`) |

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
- **Idle transaction eviction**: an open interactive transaction (`begin_transaction`) that goes untouched for `PROXYDB_TX_TIMEOUT_SECS` (default `30`) is force-rolled-back, checked every 5s — bounding how long a forgotten `commit`/`rollback`, or a client that disconnected mid-transaction, can hold that tenant's connection lock.
- **Graceful shutdown**: on `SIGTERM`/`SIGINT`, the server stops accepting new connections, lets in-flight requests finish, rolls back any transaction still open (by this point every channel has drained, so anything left open is necessarily abandoned, not a live client mid-transaction), runs a final `PRAGMA wal_checkpoint(TRUNCATE)` on every cached tenant connection, then exits.

## Observability

- Structured logging via `tracing`, controlled by the standard `RUST_LOG` env var (e.g. `RUST_LOG=proxydb_server=info,warn`). Request spans carry `tenant_id`; raw SQL text is not logged by default.
- A plain-HTTP server on `PROXYDB_METRICS_ADDR` (default `0.0.0.0:9090`) exposes:
  - `GET /healthz` — liveness.
  - `GET /readyz` — readiness (200 once the mTLS listener is up; flips back during shutdown).
  - `GET /metrics` — Prometheus exposition (`proxydb_requests_total`, `proxydb_request_duration_seconds`, `proxydb_cached_connections`, `proxydb_connections_evicted_total`, `proxydb_open_transactions`, `proxydb_transactions_expired_total`). Metrics are **not** labeled by `tenant_id` (unbounded cardinality) — use log fields for per-tenant visibility instead.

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

Create a named volume once, then run the container against it, mounting your TLS cert material from the host:

```bash
podman volume create proxydb-data

podman run --rm -p 8000:8000 -p 9090:9090 \
  -v proxydb-data:/app/data \
  -v "$PWD/certs:/app/certs:ro" \
  -e PROXYDB_TLS_CERT=/app/certs/server.crt \
  -e PROXYDB_TLS_KEY=/app/certs/server.key \
  -e PROXYDB_TLS_CLIENT_CA=/app/certs/ca.crt \
  proxydb-server
```

A named volume is preferred over a `$PWD/data` bind mount: the container runs as an unprivileged `app` user (uid 999, set in the [Dockerfile](Dockerfile)), and Podman initializes a fresh named volume with that same ownership on first use. A host bind mount instead keeps the host user's ownership, which the container's `app` user can't write to unless you `chown -R 999:999 data` yourself.

`worksh-io/works-server`'s `docker-compose.yml` deliberately takes the bind-mount tradeoff anyway (mounting this repo's own `./data`), trading that ownership caveat for being able to inspect/copy tenant `.db` files straight from the host during local dev. If `proxydb-server` fails to start from that compose file with permission-denied writes under `/app/data`, run `chown -R 999:999 data` here once.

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

### Transaction example

```bash
cargo build --release --bin proxydb-client-transaction-example
PROXYDB_TLS_CLIENT_CERT=./certs/client.crt \
PROXYDB_TLS_CLIENT_KEY=./certs/client.key \
PROXYDB_TLS_SERVER_CA=./certs/ca.crt \
./target/release/proxydb-client-transaction-example
```

Unlike `sample/client/client.rs`, this example imports `proxydb::client` directly. It walks through `begin()` → `get()` a row → a conditional `execute()` based on what it read → `commit()`, then a second `begin()` → `execute()` → `rollback()` showing the write never becomes visible outside the transaction. Use it as the template for interactive-transaction usage.

### Running tests

```bash
cargo test
```

`tests/` spawns the server logic in-process against a temporary data directory and asserts on basic query round-trips, tenant ID rejection, and batch atomicity (a failing statement rolls back the whole batch, including earlier statements that would otherwise have succeeded). `tests/transactions.rs` covers interactive transactions: commit/rollback, mid-transaction reads of uncommitted writes, per-tenant lock isolation, unknown/already-finished `tx_id` errors, idle-transaction eviction, and the `proxydb::client` ergonomic wrapper end-to-end. `src/lib.rs` also has unit tests for `validate_tenant_id`.

## Contributing

1. Keep changes small and focused.
2. Update the README when the runtime, ports, storage layout, or env vars change.
3. Prefer Podman-friendly container instructions, since Podman is the supported local container workflow here.
4. Run `cargo build --release --bin proxydb-server --bin proxydb-client --bin proxydb-client-transaction-example`, `cargo test`, or `podman build -f Dockerfile .` before opening a change that affects runtime behavior.

If you add new commands or data flow, include a short example in `sample/client/client.rs` or add a note here so the usage stays discoverable.

## License

Private. All rights reserved unless the repository owner states otherwise.
