# ProxyDB

ProxyDB is a small Rust service for managing SQLite-backed tenant databases through a network API. It is intended for local development and lightweight internal deployments where each tenant maps to its own SQLite file under `./data`.

## What It Is

The server exposes a tarpc-based RPC interface over TCP on port `8000`. The current implementation accepts a tenant ID and SQL string, opens or reuses the matching SQLite database file, and executes the query against that tenant's database.

The repository includes:

- `src/main.rs` for the server binary
- `sample/client/client.rs` for a simple client example
- `Dockerfile` for container builds
- `podman-compose.yml` for local containerized development

## The RPC Contract

Both the server and client define the same `tarpc` service (there is no shared library crate, so the definition is duplicated in each file — see `sample/client/client.rs` for a copy you can build a client from):

```rust
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<ResultSet, String>;
}

pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}
```

- `tenant_id` selects (and lazily creates) the SQLite file at `./data/<tenant_id>.db`. There is no sanitization, so treat it as trusted input.
- `sql` is executed as-is against that tenant's connection (WAL mode, cached across calls).
- On success, `ResultSet.columns` holds the column names and `ResultSet.rows` holds one `Vec<String>` per row, with every value already stringified (`NULL` becomes an empty string, blobs become `<blob:Nb>`).
- On failure, you get `Err(String)` with a prefixed message: `"DB Build Error: ..."`, `"DB Connect Error: ..."`, or `"SQL Error: ..."`.
- If you change this trait, update both `src/main.rs` and `sample/client/client.rs` together — a mismatch between the two compiles fine (they're independent binaries) but breaks at runtime since the bincode wire format no longer lines up.

## How To Use It

### Build and run locally

```bash
cargo build --release --bin proxydb-server
./target/release/proxydb-server
```

The server binds `0.0.0.0:8000` and uses `./data` for tenant database files (created automatically on startup).

### Run with Podman

Build the image:

```bash
podman build -t proxydb-server -f Dockerfile .
```

Run the container:

```bash
podman run --rm -p 8000:8000 -v "$PWD/data:/app/data" proxydb-server
```

### Run with podman-compose

```bash
podman-compose -f podman-compose.yml up --build
```

This uses the local Dockerfile, publishes port `8000`, and mounts `./data` into the container so database files persist across restarts.

### Client example

Build and run the bundled sample/load client against a running server:

```bash
cargo build --release --bin proxydb-client
./target/release/proxydb-client
```

It connects to `127.0.0.1:8000` for a hardcoded tenant (`tenant_beta`) and:

1. Sends `CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, role TEXT);`.
2. Spawns two concurrent tasks sharing cloned client handles — one runs 1000 `INSERT` calls, the other runs 1000 `SELECT * FROM users;` calls — to demonstrate the server handling concurrent reads/writes against the same tenant connection.

This is a working example of the wire protocol, not a test suite: failures are printed via `eprintln!` rather than asserted. Use `run_query` in `sample/client/client.rs` as the template for writing your own client — it drives `execute_query` and unwraps the nested `Result<Result<ResultSet, String>, RpcError>` into `anyhow::Result<ResultSet>`.

## Contributing

1. Keep changes small and focused.
2. Update the README when the runtime, ports, or storage layout changes.
3. Prefer Podman-friendly container instructions, since Podman is the supported local container workflow here.
4. Run `cargo build --release --bin proxydb-server` or `podman build -f Dockerfile .` before opening a change that affects runtime behavior.

If you add new commands or data flow, include a short example in `sample/client/client.rs` or add a note here so the usage stays discoverable.

## License

Private. All rights reserved unless the repository owner states otherwise.

