# ProxyDB: Production-Readiness Plan

## Context

ProxyDB is currently a ~156-line single-file tarpc server (`src/main.rs`) plus a sample/load-test client (`sample/client/client.rs`), with no shared library crate, no tests, no CI, no auth/TLS, an unbounded connection cache, and only `println!`/`eprintln!` for logging. It works for local dev but isn't safe to run as a real service: the TCP listener is open and unauthenticated, `tenant_id` flows unsanitized into a filesystem path, cached SQLite connections are never evicted, there's no graceful shutdown, and there's no way to run multiple SQL statements atomically (every `execute_query` call is a single autocommit statement against a connection shared by all concurrent callers for that tenant).

This plan hardens the service across four areas: transactions, security, reliability/lifecycle, and observability/ops. Key decisions already made:

- **Transactions**: implemented as a single atomic **batch RPC call** (`execute_batch`), not multi-call stateful begin/commit/rollback sessions — simpler, stateless, fits the existing per-tenant-shared-connection model without session/lock lifecycle management across round-trips.
- **Deployment topology**: `proxydb-server` is **directly network-reachable with no reverse proxy or mesh in front of it** — TLS and auth must be handled in-process.
- **Structure**: add `src/lib.rs` as a shared crate for the trait/types/validation logic, used only by `src/main.rs`. `sample/client/client.rs` stays an intentionally standalone hand-duplicated reference, per the existing CLAUDE.md convention (now covering 2 copies instead of growing to 3 with tests).

Two verified libsql/tarpc facts (against vendored source for the pinned versions — `libsql 0.9.30`, `tarpc 0.37.0`) shape the transaction and TLS design:

- `libsql`'s public `Connection::transaction()` does **not** auto-rollback on `Drop`. Every exit path from a batch must explicitly `.rollback()` or `.commit()` — an early `?` return without one leaves the shared, cached connection stuck inside an open `BEGIN` forever, corrupting every later call for that tenant.
- tarpc ships a documented pattern for wrapping raw `TcpListener` accepts in `tokio-rustls` before framing (`tarpc-0.37.0/examples/tls_over_tcp.rs`) — this is the basis for the in-process mTLS design, not a novel hack.

If an RPC trait/type changes, it must be updated in **both** `src/lib.rs` and `sample/client/client.rs` in the same commit, with a usage example added to the client, per CLAUDE.md's existing convention.

---

## Phase 0 — Foundation: shared lib crate

Unblocks writing real `tests/` integration tests (a bin crate can't be imported from `tests/`) and avoids a 3rd hand-duplicated copy of the trait. Must land first.

- [x] Create `src/lib.rs` holding: `DatabaseProxy` trait (moved from `src/main.rs`), `ResultSet`, new `BatchResult`, `pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String>`, and named error-prefix constants (`ERR_SQL`, `ERR_DB_BUILD`, `ERR_DB_CONNECT`, `ERR_TX_BEGIN`, `ERR_TX_COMMIT`, `ERR_INVALID_TENANT`) replacing today's inline string literals.
- [x] Add explicit `[lib] name = "proxydb" path = "src/lib.rs"` block to `Cargo.toml` alongside existing `[[bin]]` entries.
- [x] Update `src/main.rs` to import trait/types/constants from the new `proxydb` lib target instead of defining them inline.
- [x] Confirm `sample/client/client.rs` is left untouched at this stage (its hand-duplicated copy stays as-is until a trait change actually happens in Phase 1).
- [x] `cargo build --release --bin proxydb-server --bin proxydb-client` passes, `Cargo.lock` stays in sync.

---

## Phase 1 — Transactions: `execute_batch` RPC

### Per-tenant connection redesign (shared plumbing for transactions *and* eviction)

- [x] Replace `Arc<DashMap<String, Connection>>` with `Arc<DashMap<String, Arc<TenantEntry>>>`:
  ```rust
  struct TenantEntry {
      state: tokio::sync::Mutex<TenantState>,
      last_accessed: AtomicU64, // epoch millis, used by Phase 3 idle eviction
  }
  enum TenantState {
      Empty,
      Ready(Connection),
  }
  ```
- [x] Map entry creation stays cheap/sync (`entry(...).or_insert_with(...)`); connect-or-reuse and all `execute_query`/`execute_batch` bodies run under `entry.state.lock().await`. This serializes per-tenant access, fixing today's undocumented double-connect race on first access and giving `execute_batch` the exclusivity it needs against interleaving from concurrent callers.
- [x] Extract the existing PRAGMA-setup/connect block into a shared private helper.
- [x] Extract the existing row/column-stringification loop into a shared private helper (`collect_result_set`) used by both `execute_query` and `execute_batch`.

### RPC contract addition

- [x] Add to `src/lib.rs` (and mirror in `sample/client/client.rs`):
  ```rust
  async fn execute_batch(tenant_id: String, statements: Vec<String>) -> Result<BatchResult, String>;

  pub struct BatchResult {
      pub results: Vec<ResultSet>, // one per input statement, in order; only populated on success
  }
  ```
- [x] Add a usage example to `sample/client/client.rs` (e.g. wrap a couple of the sample's INSERTs in one `execute_batch` call).

### `execute_batch` implementation (under the tenant's `state` lock, after `validate_tenant_id`)

- [x] Empty `statements` → return `Ok(BatchResult { results: vec![] })` immediately, no BEGIN/COMMIT.
- [x] Reject `statements.len() > MAX_BATCH_STATEMENTS` (constant, e.g. 1000) with a validation error — bounds how long one request can hold the per-tenant lock.
- [x] Get-or-create the connection via the shared helper.
- [x] Begin with `conn.transaction_with_behavior(TransactionBehavior::Immediate).await` (not `Deferred`) — acquires the write lock up front, fails fast; safe since per-tenant access is already serialized.
- [x] Loop statements: `tx.query(&sql, ()).await`, collect via `collect_result_set`.
- [x] On statement failure at index `i`: call `tx.rollback().await`.
  - [x] Rollback succeeds → `Err("SQL Error (statement {i} of {n}): {err}")`.
  - [x] Rollback also fails → `Err("SQL Error (statement {i} of {n}): {err}; Rollback Error: {rollback_err}")` **and evict this tenant's entry from `connection_cache`**.
- [x] All statements succeed → `tx.commit().await`; commit failure logged via `tracing::error!` and returned as an error (no rollback needed after a failed COMMIT in SQLite's model).
- [x] Update `last_accessed`, return `Ok(BatchResult { results })`.

### Verification

- [x] Start the server, use the new `sample/client/client.rs` `execute_batch` example to confirm a batch commits atomically.
- [x] Force a mid-batch failure (e.g. a statement with a syntax error) and confirm via a follow-up plain query that earlier statements in that batch were rolled back.
- [x] `README.md` updated to document the new RPC method.

---

## Phase 2 — Security basics

### Tenant ID sanitization

- [x] Implement `validate_tenant_id` in `src/lib.rs` using an **allowlist**:
  ```rust
  !tenant_id.is_empty()
      && tenant_id.len() <= 128
      && tenant_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
  ```
- [x] Call it at the top of `execute_query` and `execute_batch`, before any cache lookup or `format!("./data/{}.db", ...)`.
- [x] Add unit tests directly in `src/lib.rs`.
- [x] Verify: a `tenant_id` containing `../` or `/` is rejected before touching the filesystem.

### In-process TLS + mTLS (auth)

Since the server is directly network-reachable with nothing in front of it, both encryption and authentication are handled in-process, following tarpc's own `examples/tls_over_tcp.rs` pattern.

- [x] Wrap raw `TcpListener::accept()` output in `tokio_rustls::TlsAcceptor::accept()` before handing the stream to `tarpc::serde_transport`'s framing.
- [x] Configure `rustls::ServerConfig` to require client certificates (`WebPkiClientVerifier` against a configured CA) — authentication and transport encryption from one mechanism.
- [x] Source server cert/key and client-CA paths from env vars (`PROXYDB_TLS_CERT`, `PROXYDB_TLS_KEY`, `PROXYDB_TLS_CLIENT_CA`), loaded once at startup; fail fast on startup if any is missing/invalid rather than falling back to plaintext.
- [x] Add new deps: `tokio-rustls`, `rustls-pemfile`.
- [x] Add a TLS-enabled connection example (client cert + key + server CA) to `sample/client/client.rs`, alongside/replacing the plaintext connect call.
- [x] Update `Dockerfile` with mount points for cert material.
- [x] Document env vars and cert generation/rotation expectations in `README.md`.
- [x] Verify: a plaintext client can no longer connect once mTLS is wired in; a properly configured TLS+cert client can.

---

## Phase 3 — Reliability & lifecycle

### Idle connection eviction

- [x] Add a background sweep task spawned from `main()`, using `TenantEntry.last_accessed`:
  ```rust
  tokio::spawn(async move {
      let mut ticker = tokio::time::interval(Duration::from_secs(60));
      loop {
          ticker.tick().await;
          let cutoff = now_millis() - idle_timeout_ms;
          connection_cache.retain(|_, entry| entry.last_accessed.load(Ordering::Relaxed) > cutoff);
      }
  });
  ```
- [x] Idle timeout configurable via `PROXYDB_IDLE_TIMEOUT_SECS` (default e.g. 1800).
- [x] Confirm in-flight requests are unaffected by eviction (they hold their own `Arc<TenantEntry>` clone).

### Graceful shutdown

- [x] Wrap the accept loop with `futures::StreamExt::take_until` against a combined `tokio::signal::ctrl_c()` / `SIGTERM` (`tokio::signal::unix::signal(SignalKind::terminate())`) future.
- [x] Confirm `for_each_concurrent(500, ...)` continues draining in-flight requests after new-accept stops.
- [x] After the accept loop resolves, best-effort run `PRAGMA wal_checkpoint(TRUNCATE);` on each cached tenant connection before exit (log failures via `tracing::warn!`, don't block shutdown on them).
- [x] Enable tokio features `"sync"`, `"signal"`, `"time"` in `Cargo.toml` (current feature list is only `["macros", "rt-multi-thread", "net"]`).

### Error-path fixes

- [x] Replace `tarpc::serde_transport::tcp::listen(...).await.unwrap()` with `?` + `anyhow::Context` for a clear startup error on bind failure.
- [x] Log dropped/errored inbound connections in the `filter_map` step via `tracing::warn!` instead of silently discarding.
- [x] Replace `.ok()` on the 5 PRAGMA setup calls with `tracing::warn!` logging on `Err`.

### Verification

- [x] Confirm idle tenant connections are evicted after the configured timeout.
- [x] Confirm `SIGTERM` during an in-flight batch lets it finish before the process exits.
- [x] `README.md` updated with new env vars and shutdown behavior.

---

## Phase 4 — Observability & ops

### Structured logging

- [x] Add `tracing` + `tracing-subscriber` (`env-filter` feature).
- [x] Replace all `println!`/`eprintln!` in `src/main.rs`.
- [x] Init via `tracing_subscriber::fmt().with_env_filter(EnvFilter::from_default_env()).init()`, controlled by `RUST_LOG`.
- [x] Instrument `execute_query`/`execute_batch` with spans capturing `tenant_id`, **excluding raw SQL text from spans by default** (log at `debug!` only if needed).

### Metrics + health

- [x] Add `metrics` + `metrics-exporter-prometheus`.
- [x] Run a small `axum::Router` on a separate configurable port (e.g. `9090`) alongside the tarpc listener in the same process — finally gives the currently-unused `axum` dependency a purpose.
- [x] `GET /healthz` — liveness.
- [x] `GET /readyz` — readiness, gated on an `Arc<AtomicBool>` flipped once the tarpc listener is bound and TLS config loaded successfully.
- [x] `GET /metrics` — Prometheus exposition.
- [x] Add metrics: `proxydb_requests_total{method, outcome}`, `proxydb_request_duration_seconds{method}`, `proxydb_cached_connections` (gauge), `proxydb_connections_evicted_total` (counter).
- [x] **Do not label metrics with `tenant_id`** — high-cardinality risk; use structured log fields for per-tenant visibility instead.
- [x] Update `Dockerfile` (`EXPOSE 9090`) and `README.md` (metrics/health endpoints, env vars).

### Tests + CI

- [x] Add dev-dependency `tempfile`.
- [x] Add `tests/execute_query.rs`: spawn the server in-process against a `tempfile::tempdir()` data dir, connect a real client built from the lib crate's trait, assert basic query round-trip and tenant_id rejection for path-traversal-style input.
- [x] Add `tests/execute_batch.rs`: assert batch atomicity (failing 2nd statement leaves 1st statement's effect rolled back, verified via a follow-up query) and error-prefix stability using the constants from Phase 0.
- [x] Add `.github/workflows/ci.yml` running `cargo build --locked --release --bin proxydb-server --bin proxydb-client` then `cargo test --locked`.

### Verification

- [x] `cargo test --locked` runs the new integration tests and passes.
- [x] `curl` against `/healthz`, `/readyz`, `/metrics` confirms expected responses.
- [x] `podman build -t proxydb-server -f Dockerfile .` succeeds with the new ports/mounts/env vars.

---

## Suggested implementation order

1. Phase 0 (lib crate extraction)
2. Phase 2's tenant ID sanitization (small, isolated, immediate risk reduction — can happen right after Phase 0)
3. Phase 1's `TenantEntry` redesign (shared plumbing for batch + eviction — land as its own commit)
4. Phase 1's `execute_batch` RPC (highest complexity/risk item — the no-auto-rollback-on-drop gotcha is easy to get subtly wrong; give it careful review + the batch-atomicity integration test)
5. Phase 3 (idle eviction, graceful shutdown, error-path logging — builds on step 3's plumbing, largely independent of step 4)
6. Phase 2's TLS/mTLS (independent subsystem, can be developed in parallel with steps 3–5)
7. Phase 4 (tracing/metrics/health/tests/CI — layer in last, once functional surface has stabilized)

---

## Status: implemented (2026-07-13)

All phases above are implemented, tested, and verified. Deviations/discoveries made during implementation, beyond what this plan originally specified:

- **Pre-existing latent bug found and fixed**: the original PRAGMA setup code called `conn.execute(...)` for `journal_mode`, `synchronous`, `temp_store`, `cache_size`, and `busy_timeout`, silently discarding the result via `.ok()`. Two of these PRAGMAs (`journal_mode`, `busy_timeout`) actually return a result row in libsql, which `execute()` rejects with "Execute returned rows" — meaning **WAL mode was never actually being enabled** in the pre-existing code, despite CLAUDE.md documenting it as active. Making PRAGMA failures visible via `tracing::warn!` (Phase 3's error-path fixes) surfaced this immediately. Fixed by switching all PRAGMA calls to `conn.query(...)` with the result row drained (`ProxyServer::apply_pragma` in `src/lib.rs`). Verified via presence of `.db-wal`/`.db-shm` files after the fix, absent before it.
- **Lib crate scope grew beyond Phase 0**: rather than stopping at moving just the trait/types/validation into `src/lib.rs`, the entire `ProxyServer` business logic (connection cache, `execute_query`/`execute_batch` handling, PRAGMA setup, batch abort/rollback) was also moved there, with `src/main.rs` reduced to process bootstrap (TLS, signal handling, metrics HTTP server). This was necessary for Phase 4's integration tests to exercise the *real* server logic in-process (via `tarpc::transport::channel::unbounded()`, no network/TLS needed for tests) rather than a reimplementation. `ProxyServer` gained a small public API (`new`, `cached_tenant_count`, `evict_idle`, `checkpoint_all`) instead of exposing its internal fields directly.
- **TLS crypto backend**: `tokio-rustls`/`rustls` default to the `aws-lc-rs` backend, which requires `cmake`/`perl` to build `aws-lc-sys` from source — risky in the Alpine-based Docker builder. Switched to the `ring` backend explicitly (`default-features = false, features = ["ring", "logging", "tls12"]`) to avoid that build dependency; confirmed via a successful `podman build`.
- **Metrics crate trimmed**: `metrics-exporter-prometheus` defaults to `http-listener` + `push-gateway` features, which pull in a second hyper/rustls stack (and `aws-lc-sys` again). Since `/metrics` is served through our own axum router, these were disabled (`default-features = false`) and only the core recorder/render API is used.
- **End-to-end verification performed**: live server+client runs (plaintext batch commit/rollback, WAL file presence, graceful shutdown with SIGTERM, mTLS handshake success/failure including an untrusted-cert and a plaintext-connection rejection test, `/healthz`/`/readyz`/`/metrics` responses reflecting real traffic), a full `cargo test --locked` run (12 tests: 4 unit + 4 `execute_query` + 4 `execute_batch` integration tests), and a `podman build` + `podman run` of the container image including an mTLS handshake against the containerized RPC port via `openssl s_client`.
