# AGENTS.md

## Layout

- Cargo project with **two binaries** declared in `Cargo.toml` via explicit `[[bin]] path = ...` (no library target, no `src/lib.rs`):
  - `proxydb-server` -> `src/main.rs` — the RPC server, the only real runtime entry point.
  - `proxydb-client` -> `sample/client/client.rs` — a sample/example + concurrency load client, **not** a test harness. Treat it as documentation-by-code.
- There is **no shared library crate**. The `DatabaseProxy` trait is hand-duplicated in both files (see "RPC contract gotcha" below). Do not "fix" this by introducing `src/lib.rs` without coordinating — the README and in-file comment call out a shared crate as a future intent, not a current design.
- Tenant databases are SQLite files created on demand at `./data/<tenant_id>.db` (`tenant_id` is used **directly as a filename**, no sanitization/escaping — see "Tenant ID handling"). `./data` is created at server startup (`std::fs::create_dir_all`) and is gitignored.
- `axum = "0.8.9"` is listed in `Cargo.toml` but is **not imported or used** anywhere in `src/main.rs` or `sample/client/client.rs`. Do not assume there is an HTTP layer; the only wire protocol is tarpc/TCP. Leave or remove it deliberately, but don't go looking for an axum router.

## Build & run

- Server build: `cargo build --release --bin proxydb-server`
- Run: `./target/release/proxydb-server` — listens on `0.0.0.0:8000` over tarpc + bincode/TCP.
- Client build (sample): `cargo build --release --bin proxydb-client`
- Run client (assumes server already up at `127.0.0.1:8000`): `./target/release/proxydb-client`
- `Cargo.lock` is committed; the Dockerfile builds with `cargo build --locked --release --bin proxydb-server`. Keep `Cargo.lock` in sync when changing dependencies.
- Container: `podman build -t proxydb-server -f Dockerfile .` then `podman run --rm -p 8000:8000 -v "$PWD/data:/app/data" proxydb-server`. Docker works too, but Podman is the documented workflow. `podman-compose.yml` is referenced by the README but is **not** checked into this repo — do not assume it exists or edit it.
- Per README contributing notes: run `cargo build --release --bin proxydb-server` (or `podman build -f Dockerfile .`) before opening a change that affects runtime behavior.

## RPC contract gotcha (most important non-obvious fact)

- The `DatabaseProxy` trait is duplicated verbatim in `src/main.rs:17` and `sample/client/client.rs:12`. They **must** stay byte-identical for the bincode wire protocol to line up. The `#[tarpc::service]` macro generates the client/server types from this trait, so any drift silently breaks the wire format.
- Current signature (preserve exactly unless updating both sides together):
  ```rust
  async fn execute_query(tenant_id: String, sql: String) -> Result<Vec<HashMap<String, String>>, String>;
  ```
- When you add/change a method or its signature: update both files in the same change, and add a usage example in `sample/client/client.rs` so the sample stays a discoverable reference.

## Server architecture (src/main.rs)

- `ProxyServer` holds `connection_cache: Arc<DashMap<String, Connection>>`. `ProxyServer: Clone` (cheap — only the `Arc` is cloned). `execute_query(self, ...)` takes ownership per call; `server.serve()` re-clones for each channel.
- **Connection caching**: first request for a tenant opens `./data/<tenant_id>.db` via `Builder::new_local(...).build()` then `.connect()`; the `Connection` is cached in the `DashMap`. Subsequent requests clone the cached `Connection`. **Cached entries are never evicted** — all later SQL for that tenant runs on the same `Connection`.
- **Listener wiring**: `tarpc::serde_transport::tcp::listen` with `Bincode::default`; `listener.config_mut().max_frame_length(usize::MAX)` — do **not** tighten this without checking that large result sets still fit. `filter_map(|r| future::ready(r.ok()))` silently drops errored inbound connections; each accepted channel is `tokio::spawn`'d with `BaseChannel::with_defaults`.
- **Return shape**: `Vec<HashMap<String, String>>` — one map per row, keyed by column name. Values are always rendered to `String` (clients depend on this string-typed shape, not raw `Value`s):
  - `Value::Null`        -> `"null"` (the literal string, not empty, not JSON `null`)
  - `Value::Integer(i)`  -> `i.to_string()`
  - `Value::Real(f)`     -> `f.to_string()`
  - `Value::Text(t)`     -> `t.clone()`
  - `Value::Blob(b)`     -> `"<blob: N bytes>"` where N = `b.len()`
  - Unknown column name  -> `"unknown_col"` (fallback in `column_name()`)
- **Error returns**: failures are returned as `Err(String)` with convention-prefixed messages: `"DB Build Error: ..."`, `"DB Connect Error: ..."`, `"SQL Error: ..."`. The sample client just wraps with `anyhow::Error::msg` — there is no prefix-matching contract, but keep the prefixes stable if you touch error paths.
- **Log line**: `✅ Executed SQL for tenant '...': ...` printed after each successful query — preserve the emoji prefix if you touch logging. Startup log: `tarpc Turso Proxy listening on <addr>`.

## Sample client behavior (sample/client/client.rs)

- Connects to `127.0.0.1:8000` with `tarpc::serde_transport::tcp::connect(..., Bincode::default)`, builds `DatabaseProxyClient::new(config, transport).spawn()`.
- Hardcodes tenant `"tenant_beta"` and runs `CREATE TABLE IF NOT EXISTS users (...)`, then spawns **two concurrent `tokio::spawn` tasks** (1000 iters each) sharing cloned client handles: one INSERTs `User{i}/Role{i}`, one repeatedly `SELECT * FROM users`. This is a concurrency/load demonstration, not assertions — treat failures as log lines (`eprintln!`), not test failures.
- `run_query` is the small helper that drives `execute_query` and flattens the `Result<Result<..>, ..>`.

## Tenant ID handling

- `tenant_id` flows straight into `format!("./data/{}.db", tenant_id)` with **no path sanitization**. Today the only caller is the trusted sample client, but if you ever source `tenant_id` from untrusted input, add validation (reject `/`, `..`, empty, NUL, etc.) before it reaches the filesystem. Do not assume the server is safe against path traversal today.

## Stack & versions

- `edition = "2024"`, Rust `1.96` pinned in the Dockerfile builder image.
- Key deps (versions from `Cargo.lock`): `tarpc 0.37.0` (`tokio1`, `tcp`, `serde-transport`, `serde-transport-bincode` features), `tokio-serde 0.9.0` (`bincode`), `libsql 0.9.30` (local SQLite via `Builder::new_local`), `dashmap 6.2.1`, `tokio 1.52.3` (`macros`, `rt-multi-thread`, `net`), `anyhow 1.0`, `serde 1.0`, `serde_json 1.0.150`, `futures 0.3.32`, `axum 0.8.9` (declared, **unused** — see Layout).
- The running server is single-process `#[tokio::main]`; there is no separate worker pool, no config file, no env-var configuration, and no graceful shutdown handler.

## Container / Dockerfile notes

- Multi-stage: `rust:1.96-alpine3.21` builder -> `debian:buster-slim` runtime.
- Builder needs `apk add --no-cache musl-dev` (required for openssl-style crates on Alpine). Keep it if the dependency surface changes.
- Runtime stage rewrites apt sources to `archive.debian.org` and **strips `buster-updates`** — this is **intentional** (buster is EOL and only archive.debian.org still serves it). Do not "fix" it. Only `lsof` is installed in the runtime image.
- Runtime runs as an unprivileged `app` user (`groupadd`/`useradd`), WORKDIR `/app`, data at `/app/data` (owned by `app`). Only the server binary is copied in — the client is not in the runtime image.

## Style & tooling

- No `rustfmt.toml`, no `clippy.toml`, no pre-commit, no CI workflows, no `.github/`, no `opencode.json`, no test files.
- There are **no automated tests** in this repo. Do not invent `cargo test` invocations against nonexistent suites; verify behavior by running the server and the sample client against it (see Build & run). There is no lint or typecheck command configured either — `cargo build` is the only verification.
- No linter or formatter is configured. Match the existing 4-space indent, `snake_case` (single-word) filenames, and section-banner comments (`// ----- N. ... -----`) already used in `main.rs`/`client.rs`.

## Conventions for changes

- Keep changes small and update `README.md` when ports, storage layout, or runtime commands change (per repo's contributing notes). README is the user-facing doc; this file is the agent-facing one.
- If you add a new RPC method: update the trait in **both** `src/main.rs` and `sample/client/client.rs` in the same change, and add a usage example in `sample/client/client.rs` so it stays discoverable.
- Do not commit `./data` or `./target` (both gitignored). Do not commit a `podman-compose.yml` expecting it to exist.
- When changing dependencies, update `Cargo.lock` and remember the Dockerfile uses `--locked`; an out-of-sync lockfile will break the container build but not necessarily the local build.