# sqlx-style client library with interactive transactions

## Context

ProxyDB currently exposes two RPC methods (`execute_query`, `execute_batch`) via the
`DatabaseProxy` tarpc trait in [src/lib.rs](../../src/lib.rs). `execute_batch` gives atomic
multi-statement commits, but only when every statement is known *up front* in one round
trip — there's no way to run a query, inspect its result, and decide the next statement
inside the same transaction, the way `sqlx::Pool::begin()` works. Callers today
(`sample/client/client.rs`) hand-roll raw `DatabaseProxyClient` calls with no ergonomic
wrapper.

The goal: add a `proxydb::client` module providing an sqlx-flavored API —
`query`/`get`/`select`/`execute` plus `begin()`/`commit()`/`rollback()` — backed by new
*interactive* transaction RPCs (chosen over a client-side-buffered `execute_batch`
wrapper because it's the only way to support reading a row mid-transaction and branching
on it, matching real sqlx semantics). This requires new server-side session state, since
a transaction now spans multiple independent RPC calls instead of one.

Key architectural tradeoff (deliberately accepted): an open transaction holds the
tenant's existing per-tenant connection lock (`TenantEntry.state`) across all those
calls, so it blocks every other request for that tenant until it commits, rolls back, or
times out. This is why a short, dedicated transaction timeout (separate from the existing
1800s idle-connection timeout) is part of the design, not an afterthought.

## Phases

### Phase 1 — Wire protocol & server session state (`src/lib.rs`)

- [x] Add `ExecuteResult { rows_affected: u64, last_insert_rowid: i64 }` wire type.
- [x] Confirm exact `libsql 0.9.30` API for affected-row count / `last_insert_rowid`
      (`Connection` vs `Transaction`) before wiring `execute`/`tx_execute`.
- [x] Extend `DatabaseProxy` trait — **append** (don't insert) after `execute_batch`:
      `execute`, `begin_transaction`, `tx_query`, `tx_execute`, `commit_transaction`,
      `rollback_transaction`.
- [x] Change `TenantEntry.state` from `Mutex<TenantState>` to `Arc<Mutex<TenantState>>` so
      `begin_transaction` can take an owned lock guard (`lock_owned()`) that outlives the
      RPC call.
- [x] Add `TxSession { tx: Option<libsql::Transaction>, tenant_id, _tenant_guard:
      OwnedMutexGuard<TenantState>, last_activity: AtomicU64 }` and
      `tx_sessions: Arc<DashMap<String, Mutex<TxSession>>>` keyed by UUID `tx_id`.
- [x] Implement `begin_transaction`: validate tenant_id → `lock_owned()` → open/reuse
      connection → `transaction_with_behavior(Immediate)` → generate UUID → insert into
      `tx_sessions` → return id.
- [x] Implement `tx_query`/`tx_execute`: look up by `tx_id` (`ERR_TX_NOT_FOUND` if
      missing), lock inner `Mutex<TxSession>`, run against `tx.as_ref()`, bump
      `last_activity`.
- [x] Implement `commit_transaction`/`rollback_transaction`: `tx_sessions.remove()` first,
      lock, `.take()` the `Transaction`, call `.commit()`/`.rollback()` — dropping the
      session releases `_tenant_guard`, unblocking the tenant.
- [x] Add `ProxyServer::evict_expired_transactions(&self, timeout: Duration) -> usize`
      (mirrors `evict_idle`): force-rollback + remove entries idle past `timeout`, log a
      warning, increment `proxydb_transactions_expired_total`. Plain method, callable
      directly from tests (no need to wait on a real timer).
- [x] Add `ProxyServer::rollback_all_transactions(&self)`: drains and rolls back every
      remaining `tx_sessions` entry (used at shutdown — see Phase 2).
- [x] Add `ERR_TX_NOT_FOUND` error prefix constant alongside existing `ERR_TX_BEGIN`/`ERR_TX_COMMIT`.
- [x] Wire the 6 new RPCs through the existing `finish_request` metrics wrapper.
- [x] Add gauge `proxydb_open_transactions` (`tx_sessions.len()`) and counter
      `proxydb_transactions_expired_total`.

### Phase 2 — Server wiring (`src/main.rs`)

- [x] Add `PROXYDB_TX_TIMEOUT_SECS` env var, default **30** (deliberately much shorter
      than `PROXYDB_IDLE_TIMEOUT_SECS`'s 1800, since an open transaction blocks the whole
      tenant).
- [x] Add a periodic sweep task (same shape as `spawn_idle_eviction_sweep`) calling
      `server_state.evict_expired_transactions(...)` every tick.
- [x] Insert `server_state.rollback_all_transactions().await;` immediately before the
      existing `checkpoint_all()` call in the shutdown path — safe because by that point
      every tarpc channel has already fully drained, so any transaction still open is
      necessarily abandoned, not a live client mid-transaction.

### Phase 3 — Client library (`src/client.rs`, new module)

- [x] Add `pub mod client;` to `src/lib.rs`.
- [x] Implement `Row { columns: Arc<[String]>, values: Vec<String> }` with
      `get(col)`/`column(i)`/`columns()`.
- [x] Implement `ProxyClient { inner: DatabaseProxyClient, tenant_id: String }` with
      `new()`, `query()` (raw `execute_query`), `select()` (all rows), `get()` (first row),
      `execute()` (new `execute` RPC), `begin()` (→ `Transaction`).
- [x] Implement `Transaction { inner: DatabaseProxyClient, tx_id: String, finished: bool }`
      with `query()`/`select()`/`get()`/`execute()` mirroring `ProxyClient` but via
      `tx_query`/`tx_execute`, plus `commit(self)`/`rollback(self)`.
- [x] Implement `Drop for Transaction`: `tracing::warn!` if `!finished` (best-effort only —
      the real safety net is the server-side timeout sweep from Phase 1, since Drop never
      runs if the process/connection just dies).
- [x] Factor `ResultSet` → `Vec<Row>`/`Option<Row>` conversion into one shared free
      function used by both `ProxyClient` and `Transaction` (avoid duplicating the same
      dispatch twice).
- [x] Explicitly out of scope: generic `FromRow`/typed deserialization — this only wraps
      the existing stringly-typed `ResultSet`/`ExecuteResult`.

### Phase 4 — Sample / reference clients

- [x] Update `sample/client/client.rs`'s hand-duplicated trait copy to add the 6 new
      methods in matching order (repo convention), even though its own `main()` keeps
      demonstrating the raw/duplicated-trait style.
- [x] Add new example binary `sample/client/transaction_example.rs` (+ matching
      `[[bin]]` entry in `Cargo.toml`) that imports `proxydb::client` directly and
      demonstrates: `begin()` → `get()` a row → conditionally `execute()` based on what it
      read → `commit()`; plus a second run showing `rollback()` discarding writes.

### Phase 5 — Tests (`tests/transactions.rs`, new file)

- [x] Commit persists writes made via `tx_execute`/`Transaction::execute`.
- [x] Rollback discards writes.
- [x] A query inside the transaction (`tx_query`) sees its own uncommitted writes.
- [x] A concurrent request against a *different* tenant is not blocked by an open
      transaction on this one (proves the lock is per-tenant, not global).
- [x] Unknown `tx_id` on `tx_query`/`commit_transaction`/`rollback_transaction` →
      `ERR_TX_NOT_FOUND`.
- [x] Double-commit / commit-after-rollback on the same `tx_id` errors cleanly.
- [x] `evict_expired_transactions(short_timeout)` force-rolls-back an idle transaction and
      frees the tenant lock (verify a subsequent `execute_query` on that tenant succeeds
      immediately afterward).
- [x] `ExecuteResult.rows_affected`/`last_insert_rowid` correctness for both top-level
      `execute` and `tx_execute`.

### Phase 6 — Docs

- [x] Update `README.md`: new RPC methods in the contract table,
      `PROXYDB_TX_TIMEOUT_SECS` in the env var table, a new "Client library" section
      describing `proxydb::client`, and a mention of `transaction_example` alongside the
      existing sample-client section.
- [x] Leave `AGENTS.md` as-is — already stale relative to current code (predates
      `src/lib.rs`, mTLS, `execute_batch`); treat as a separate pre-existing cleanup item,
      not in scope here.

### Phase 7 — Verification

- [x] `cargo build --release --bin proxydb-server --bin proxydb-client --bin
      proxydb-client-transaction-example` — confirms wire compatibility across all three
      crates.
- [x] `cargo test` — new `tests/transactions.rs` plus existing suites must pass.
- [x] Run the server locally (mTLS env vars per README) and run `transaction_example`
      against it: a live begin → get → execute → commit, and a begin → rollback flow,
      end-to-end (not just unit-tested).
- [x] Manually verify the blocking tradeoff is real and bounded: open a transaction, issue
      a concurrent `execute_query` for the same tenant (should queue), let it hit the 30s
      `PROXYDB_TX_TIMEOUT_SECS`, and confirm the queued call unblocks automatically.
