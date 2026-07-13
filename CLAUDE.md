# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

ProxyDB is a small Rust service that exposes a tarpc RPC interface (TCP + bincode) for executing SQL against per-tenant SQLite databases. Each tenant maps to its own file at `./data/<tenant_id>.db`, opened on demand via `libsql`. It's built for local dev / lightweight internal deployment, not as a hardened multi-tenant system.

## Build & run

```bash
cargo build --release --bin proxydb-server   # server: src/main.rs
cargo build --release --bin proxydb-client   # sample/load client: sample/client/client.rs
./target/release/proxydb-server              # listens on 0.0.0.0:8000
./target/release/proxydb-client              # assumes server already up at 127.0.0.1:8000
```

Container (Podman is the documented workflow; Docker works too):

```bash
podman build -t proxydb-server -f Dockerfile .
podman run --rm -p 8000:8000 -v "$PWD/data:/app/data" proxydb-server
```

The Dockerfile builds with `--locked`, so keep `Cargo.lock` committed and in sync with `Cargo.toml` — an out-of-sync lockfile breaks the container build even if the local build still works.

**There are no automated tests, no lint config (no `rustfmt.toml`/`clippy.toml`), and no CI.** `cargo build` (both binaries) is the only verification available. Validate behavior by running the server and pointing the sample client at it.

## Architecture

Two independent binaries declared via explicit `[[bin]] path = ...` in `Cargo.toml` — there is **no shared library crate** (`src/lib.rs` doesn't exist):
- `proxydb-server` → [src/main.rs](src/main.rs) — the real runtime entry point.
- `proxydb-client` → [sample/client/client.rs](sample/client/client.rs) — a sample/load-test client (two concurrent `tokio::spawn` tasks doing 1000 INSERTs / 1000 SELECTs against tenant `"tenant_beta"`), not a test harness. Its failures are `eprintln!` log lines, not assertions.

Because there's no shared crate, the `#[tarpc::service] trait DatabaseProxy { ... }` and its `ResultSet { columns: Vec<String>, rows: Vec<Vec<String>> }` return type are **hand-duplicated** in both files. The macro generates the client/server types from this trait, so both copies must stay byte-identical or the bincode wire format silently breaks (mismatched types still compile — they just fail/misbehave at runtime, since server and client are separate crates from tarpc's point of view). If you touch either side of the RPC contract, update both files in the same change and verify with a live run (start the server, run the client) — a compile pass alone won't catch drift.

### Server (`src/main.rs`)

- `ProxyServer { connection_cache: Arc<DashMap<String, Connection>> }`, `Clone`-cheap (only the `Arc` clones). `execute_query` takes `self` by value per call.
- **Connection caching, never evicted**: first request for a tenant opens `./data/<tenant_id>.db` via `Builder::new_local(...).build().connect()`, applies PRAGMAs (`journal_mode=WAL`, `synchronous=NORMAL`, `temp_store=MEMORY`, `cache_size=-20000`, `busy_timeout=5000`), and caches the `Connection` in the `DashMap`. All later SQL for that tenant reuses this same cached connection — there's no eviction/expiry.
- **Listener**: `tarpc::serde_transport::tcp::listen` with `Bincode::default`, `max_frame_length(usize::MAX)` (don't tighten without checking large result sets still fit), `filter_map` silently drops errored inbound connections, and each accepted channel is handled via `for_each_concurrent(500, ...)` (bounded concurrent channel handling) with `tokio::spawn`-style execution per channel.
- **Error convention**: failures return `Err(String)` with stable prefixes — `"DB Build Error: ..."`, `"DB Connect Error: ..."`, `"SQL Error: ..."`. Keep these prefixes stable if you touch error paths.
- Row values are always stringified (`Value::Integer`/`Real` via `to_string()`, `Value::Text` passed through, `Value::Blob` as `<blob:Nb>`, `Value::Null` as an empty string in the current `ResultSet` shape).

### Tenant ID handling — no path sanitization

`tenant_id` flows straight into `format!("./data/{}.db", tenant_id)` with no validation. Today the only caller is the trusted sample client. If `tenant_id` is ever sourced from untrusted input, add validation (reject `/`, `..`, empty, NUL, etc.) before it reaches the filesystem — do not assume the server is safe against path traversal today.

### `axum` dependency is unused

`axum` is listed in `Cargo.toml` but not imported anywhere. There is no HTTP layer — the only wire protocol is tarpc/TCP. Don't go looking for an axum router; if you remove or use it, do so deliberately.

## Conventions for changes

- If you add/change an RPC method: update the `DatabaseProxy` trait in **both** `src/main.rs` and `sample/client/client.rs` in the same change, and add a usage example in `sample/client/client.rs` so the sample stays a discoverable reference.
- Update `README.md` when ports, storage layout, or runtime commands change.
- Don't commit `./data` or `./target` (gitignored). `podman-compose.yml` is referenced by the README but is not checked into this repo — don't assume it exists.
- Match existing style: 4-space indent, `snake_case` filenames, section-banner comments (`// ---... N. ... ---`) already used in both binaries.

## Stack notes

- `edition = "2024"`, Rust `1.96` pinned in the Dockerfile builder (`rust:1.96-alpine3.21` → `debian:buster-slim` runtime, multi-stage).
- Key deps (from `Cargo.lock`): `tarpc 0.37.0`, `tokio-serde 0.9.0` (bincode), `libsql 0.9.30`, `dashmap 6.2.1`, `tokio 1.52.3`, `anyhow`, `serde`, `serde_json`, `futures`.
- Single-process `#[tokio::main]` — no config file, no env-var configuration, no graceful shutdown handler.
- Dockerfile runtime stage intentionally rewrites apt sources to `archive.debian.org` and strips `buster-updates` (buster is EOL; only the archive still serves it) — this is deliberate, not a bug to fix.
