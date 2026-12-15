# proxydb: a lean runtime, and more than one connection per database

Status: plan, 2026-12-14; decisions D1–D12 answered the same day (§3). Built so far: §0, phase R, L0, L1, L2, L3, C, L4, L5, L6, L7 (proxydb's side). Order: R, L0, L1, L2, L3, C, L4, L5, L6, L7.

## Context

proxydb has to run on a small node: a self-hosted works-n0 box, a
half-vCPU cloud container, beside works-server on one VM. Today it sizes
itself for a big host and **nothing bounds its memory**. Meanwhile each
SQLite tenant has **exactly one connection**, so one tenant's reads queue
behind its own writes, and behind any interactive transaction for up to
`PROXYDB_TX_TIMEOUT_SECS`.

This plan has two goals:

1. **Small.** proxydb runs within a fixed memory and CPU budget that you
   set, holds that budget under bursts and large results, and refuses work
   it can't fit instead of being OOM-killed.
2. **Multi-connection.** A database can have more than one connection:
   readers beside the writer on a SQLite tenant (§5), more than one channel
   from a client (§6), and, if we decide to, more than one Postgres
   cluster (§7).

### What "small" means (proposed targets, D1)

| Profile | Limit | Load it must hold |
|---|---|---|
| `small` | 0.5 vCPU, **128 MiB** cgroup limit | 100 tenant files, 30 active at once, 200 req/s mixed (80 % reads), read p99 < 50 ms; a 200 MB result is refused, not an OOM |
| stretch | 0.25 vCPU, 64 MiB | the same at 100 req/s |
| `standard` | today's host | no regression against the L0 baseline |

The idle stack today: `proxydb-server` 4.4 MiB RSS with 3 cached tenants.
At idle the problem is invisible. It shows up when tenants are active and
under bursts.

## 0. Found while reading: step-time errors were swallowed (fixed)

`collect_result_set` looped on `while let Ok(Some(row))`. libsql runs a
statement on its first `next()`, so a UNIQUE violation, a trigger `RAISE`
or a runtime error ended the loop as an **empty success**: a failed
`INSERT … RETURNING` returned `Ok([])`, and `execute_batch` committed the
statements around the failed one. Fixed in **#7 (`3ec09f6`)** with two
regression tests. Consumers get the fix only after they bump their `rev`
(a `L1` follow-up, below). Their own suites may then show failures that
were hidden until now. Those failures are real bugs, not regressions.

## 1. Where the memory goes today

| What | Where | Bound today |
|---|---|---|
| SQLite page cache: **20 MB per open tenant** | `engine/sqlite.rs` `PRAGMA cache_size = -20000` | none. Every tenant touched in the last 30 min (`PROXYDB_IDLE_TIMEOUT_SECS`) stays open; 25 tenants ≈ 500 MB ceiling |
| `temp_store = MEMORY` | same | none: a large `ORDER BY`/`GROUP BY` or a temp index sorts in RAM |
| Result sets, materialized whole | `collect_result_set`, `postgres.rs` `result_set` | none. `Vec<Vec<ProxyValue>>`, then a full bincode copy for the frame: ~2–3× the rows at peak |
| Inbound frames | `main.rs` `max_frame_length(usize::MAX)`, same in `client.rs` | none. A corrupt or hostile length prefix allocates that much |
| In-flight requests | `serve_connection` `for_each_concurrent(None)` × 500 channels | none. A burst queues every decoded request in memory, each waiting on a tenant mutex |
| Postgres pools | `PROXYDB_PG_WRITE_POOL_MAX` 32, `READ_POOL_MAX` 32 per replica | count only. No idle reaping, so a pool that grew in a burst never shrinks |
| Prepared statements per PG connection | `prepare_cached` | unbounded (the plans live in the Postgres backends: that's Postgres memory, not ours) |
| `tenant_permits`, `Fences` | `postgres.rs` DashMaps | grow by one small entry per tenant, never pruned |
| Allocator | musl's malloc (`rust:alpine` builder, static) | fragments under multi-threaded churn, and RSS rarely falls back |

## 2. Where the CPU goes today

| What | Where | Note |
|---|---|---|
| **SQLite runs on the async workers** | libsql 0.9.30 `local/impls.rs`: `async fn query` calls the C API inline, with no `spawn_blocking` | a slow tenant query stalls a tokio worker. On 1 vCPU that is *the* worker: TLS, timers and every other tenant wait |
| SQL parsed on every call | `conn.query(sql, …)`, no statement cache on SQLite | works-core sends the same few hundred statements over and over |
| Six round trips per tenant open | six `apply_pragma` calls | an open costs little, until a small cache size makes reopening frequent (L1) |
| Registry lookup per request, mixed mode | `registry.rs` `resolve`: a file-backed tenant with no row is **not cached**, so every request costs a Postgres query plus a `stat` | only when `PROXYDB_ENGINES` names postgres |
| Replica poller every 25 ms | `poll_replicas` | (1 + replicas) queries × 40/s, forever |
| malloc under contention | musl | the biggest win per line of code changed for Rust services on alpine |
| Release profile | no `[profile.release]` | default codegen-units 16, no LTO |
| Per-request spans | `#[tracing::instrument]` at INFO | a span allocation plus field formatting per RPC (measure first) |

## 2a. Peaks and failed commits: what else turned up

These came from tracing how proxydb behaves under peak traffic and when a
COMMIT fails. None of them is about size, but each one decides whether a
small node survives a bad minute, so they come first (phase **R**).

| Finding | Where | What it does |
|---|---|---|
| **TLS handshakes run one at a time, with no timeout** | `main.rs`: a sequential `.then(acceptor.accept)` on the accept stream | one slow or silent client (TCP open, no ClientHello) blocks every new connection behind it. Matters most after a restart, when every service redials at once |
| **A panic in one request ends the process** | `serve_connection` runs request futures inline (`for_each_concurrent`), and `main` awaits them inside its own `select!`. Nothing is spawned, so nothing catches the unwind | any panic in request code takes proxydb down for every tenant |
| **A failed COMMIT, then a failed ROLLBACK, panics (SQLite)** | libsql 0.9.30 `local/transaction.rs`: a dropped transaction that is not in autocommit runs `do_rollback().unwrap()` | normally this is what cleans up a failed commit. Tested: a deferred foreign key failing at COMMIT leaves the tenant clean, and the `tx_id` is gone. But if that ROLLBACK also fails (disk full, I/O error), it panics, and by the row above the process ends |
| **No timeout on a Postgres pool checkout** | `postgres.rs` `checkout`: `pool.get()` with no `Timeouts` | when the pool is exhausted, a request waits until the caller's tarpc deadline (10 s by default) and fails with a deadline error, not with an `ERR_*` from proxydb |
| **A commit whose connection dies has an unknown outcome** | both engines' `commit`, and the client↔proxydb link | the caller gets `ERR_TX_COMMIT` or `Shutdown`, but the commit may have gone through. The client never resends a commit, which is correct, but nothing lets the caller find out what happened |
| **CLAUDE.md is out of date** | "A libsql `Transaction` does not roll back on drop" | with libsql 0.9.30 local connections it does, through that `unwrap`. Explicit commit/rollback is still the rule, because it is what avoids the panic |

## 3. Decisions (answered 2026-12-14)

- **D1. Budgets.** `small` = 0.5 vCPU / 128 MiB, holding the load in the
  table above. 0.25 vCPU / 64 MiB stays a stretch goal. *(Q3: accepted as
  proposed.)*
- **D2. Profiles, not a hundred knobs.** `PROXYDB_PROFILE=small|standard`
  (default `standard`, which keeps today's behaviour) sets the defaults in
  §8. Every individual variable still overrides its profile.
- **D3. Refuse rather than die.** A result over the cap, a frame over the
  cap, or a full queue is an error under an **existing** prefix (`ERR_SQL`,
  `ERR_VALIDATION`, `ERR_DB_CONNECT`) with a plain sentence. No new `ERR_*`
  prefix, so works-core's error classification stays as it is.
- **D4. Swap libsql's async wrapper for the rusqlite API, on libsql's C
  core.** *(Q2: swap.)* The swap is part of L3. **It must be
  `libsql-rusqlite`** (the rusqlite fork linked against `libsql-ffi`,
  already in our dependency tree), **not stock `rusqlite`**. works-core's
  knowledge search uses libsql's vector type, functions and vector index
  on SQLite tenants (`service/knowledge/search.rs`, migration
  `0167_knw_ann.sql`, `tests/sqlite_search.rs`). Stock SQLite can't run
  those, and can't even open a file that holds a `libsql_vector_idx`. What
  we gain is the same file format, a sync API for the blocking pool,
  `prepare_cached`, and `set_drop_behavior` control (§2a: no panicking
  drop). The sqlite_search and migrate tests are the gate.
- **D5. Readers are opt-in until they're proven.** `standard` starts with
  `PROXYDB_SQLITE_READERS=0` (today's single connection) and flips to 2
  after a soak on the stack. `small` gets 2 from the start. *(D5: accepted.)*
- **D6. Multi-connection means all four.** *(Q1.)* Readers per SQLite
  tenant (L4), several client channels (L5), several Postgres clusters
  (L6), and **a tenant's data on an external Postgres server** (L7, §7a).
- **D7. External databases hold tenant data, on Postgres first.** A
  customer's own Postgres server holds that tenant's whole works-core
  database: a third place a tenant can live, beside our SQLite files and
  our Postgres. It is not a read-only data source. MySQL and SQL Server
  are not planned. *(External DB questions.)*
- **D8. A lite image.** *(Q4: yes.)* `proxydb:<ver>-lite` is built with
  the Cargo feature `postgres` off, for self-hosted nodes that only hold
  SQLite tenants. L2 makes `postgres` a feature; CI and the release build
  both images.
- **D9. A commit key for batches only.** *(Q5.)* `execute_batch` can carry
  an idempotency key, and `commit_status(tenant, key)` says whether that
  batch landed. Interactive transactions keep the never-resend rule.
  Phase C.
- **D10. External databases are a paid add-on, and the customer owns
  their server.** *(Q6.)* works-account gets an entitlement
  `external_database`, available on paid plans. works-admin's
  registration refuses a tenant whose signed entitlement doesn't carry
  it. When the server is slow or down, the business sees a clear banner
  ("your database server is unreachable"), the same way maintenance
  windows show today. We support proxydb's side only, and the add-on's
  terms say so.
- **D11. New tenants go to the cluster with the fewest tenants**
  *(L6)*, unless an operator pins one by name (`PROXYDB_PG_PLACE=fewest`
  by default, or `<cluster>`). External clusters are never chosen
  automatically.
- **D12. The `standard` result cap is measured, not guessed** *(L1)*. L0
  ships the `proxydb_result_bytes` histogram, it runs on the stack for a
  few days, and the cap is set at about 4× the largest real result.
  `small` stays at 32 MiB.

## 4. Phases

Each phase merges on its own with `cargo test` green and the client-only
build checked (`cargo check --lib --no-default-features`). Wire-contract
rules stay as in CLAUDE.md: methods and `ProxyValue` variants are appended
only, and no `ERR_*` text changes.

### R: robustness first (small, no contract change)

- [x] **Concurrent, bounded TLS handshakes.** Each accepted socket does its
      handshake in its own task, under `PROXYDB_TLS_HANDSHAKE_TIMEOUT_SECS`
      (default 10), with at most `PROXYDB_MAX_HANDSHAKES` (default 64,
      `small` 16) in flight. A socket that times out is closed and counted
      (`proxydb_tls_handshake_failures_total{reason}`). Test: a raw TCP
      connection that never speaks TLS doesn't stop a second, real client
      from connecting and querying.
- [x] **A panic fails one request, not the process.** `serve_connection`
      runs each request future in `tokio::spawn` and awaits the
      `JoinHandle` inside `for_each_concurrent`, so graceful shutdown still
      drains every request. tarpc checks the deadline inside the request
      future, so that behaviour moves into the task with it. A panicked
      request sends no response: its caller hits the deadline, and
      `proxydb_request_panics_total` counts it. Test: a `#[cfg(test)]` hook
      panics inside one request, and the next request on the same channel
      succeeds.
- [x] **SQLite never relies on libsql's drop to roll back.** On a failed
      COMMIT (interactive or batch): if `conn.is_autocommit()` is false,
      send ROLLBACK ourselves. If that fails, **evict the connection** (as
      `abort_batch` already does) and stop the tenant's lock being reused
      on a connection that might still hold a transaction. The aim is that
      libsql's `Drop` only ever sees autocommit and does nothing. The panic
      isolation above is the backstop if it doesn't. Test: the deferred
      foreign key case (COMMIT fails, tenant clean, `tx_id` gone,
      `ERR_TX_COMMIT` keeps SQLite's reason), plus a `#[cfg(test)]` hook
      that makes the ROLLBACK fail: the tenant gets a fresh connection, and
      the process stays up.
- [x] **Postgres checkout timeout.** `PROXYDB_PG_CHECKOUT_TIMEOUT_MS`
      (default 5000) on `pool.get()` and on the tenant permit. When it
      expires, the request fails with
      `ERR_DB_CONNECT connection pool busy (32 in use)`, an existing prefix
      (D3). Before choosing the text, check how works-core classifies
      `ERR_DB_CONNECT` (retry or fail).
- [x] **State the commit-outcome rule.** In CLAUDE.md and on
      `client::Tx::commit`: a commit that errors with `ERR_TX_COMMIT` or a
      transport error may have been applied, so never resend it; read
      something back to find out. Batches get a checkable answer in
      phase C (D9); interactive transactions keep this rule.
- [x] Fix the CLAUDE.md line on libsql's drop behaviour (table above).
- [x] Found while testing: provisioning a tenant holds two Postgres
      connections at once, so a primary pool of one waited on itself
      forever. `primary_pool` now builds at least two.

Done 2026-12-14 (`feat/phase-r`). Tests: `src/engine/sqlite.rs` (a failed
commit leaves the tenant clean; a failed rollback abandons the connection
instead of panicking, for both batches and interactive transactions),
`src/server/mod.rs` (a panicking request fails alone), `tests/listen.rs`
(a silent client doesn't block the next one, and this test fails against
the old one-at-a-time accept loop; slow handshakes are closed; untrusted
certificates are refused), `tests/postgres.rs` (pool and per-tenant
checkout timeouts). Default suite, client-only build, and every
`pg-tests` suite, including the replica suite, are green.

### L0: measure first (nothing changes for callers)

- [x] Gauges on `/metrics`: `process_resident_memory_bytes` (from
      `/proc/self/statm`, 0 elsewhere), `proxydb_sqlite_memory_bytes`
      (`sqlite3_memory_used` via `libsql-ffi`), `proxydb_sqlite_connections{role}`,
      `proxydb_inflight_requests`, `proxydb_queued_requests`.
- [x] Load scenario in `sample/client/` (`proxydb-client bench`): N tenant
      files, A active, a read/write mix, concurrency C, one oversized result.
      Prints throughput and p50/p99.
- [x] `docs/bench.md`: run the image under OrbStack with `--memory 128m --cpus 0.5`
      and read `memory.peak` from the cgroup. Record the **baseline**
      (today's master) in this file before L1 lands.

Done 2026-12-14. The meters are `process_resident_memory_bytes`,
`proxydb_sqlite_memory_bytes` and `proxydb_sqlite_memory_highwater_bytes`
(set at scrape time), `proxydb_inflight_requests`, and the
`proxydb_result_bytes` histogram. `proxydb_sqlite_connections{role}` waits
for L4 (`proxydb_cached_connections` counts them until then), and
`proxydb_queued_requests` for L1's semaphore. The bench is
`sample/bench/bench.rs` plus `sample/bench/run.sh`, and the results are in
`docs/bench.md`.
**Baseline:** OOM-killed at 128 MiB while seeding 100 tenants. With 1 GiB
it peaks at 557 MiB, with reads at p99 104 ms against a 50 ms target.

### L1: bound the memory

- [x] `PROXYDB_SQLITE_CACHE_KB` replaces the hardcoded 20 MB (`standard`
      20000, `small` 2000).
- [x] **A process-wide SQLite ceiling**: `sqlite3_soft_heap_limit64`
      (`PROXYDB_SQLITE_HEAP_MB`, `small` 48). Page caches shrink to stay
      under it, instead of every tenant keeping its own 20 MB. First verify
      that libsql-ffi exposes the call and that the bundled build honours it.
- [x] **A cap on open connections, oldest closed first**:
      `PROXYDB_SQLITE_MAX_OPEN` (`small` 32). When the cap is reached, the
      least recently used idle tenant is evicted. A tenant that is in use
      (its mutex is held, or a transaction is open) is never evicted. The
      30-minute idle sweep stays, and `small` shortens it to 300 s.
- [x] Tenant open sends its PRAGMAs in one `execute_batch`.
- [x] `small`: `temp_store = DEFAULT` (sorts spill to files; point
      `SQLITE_TMPDIR` at a directory on the data volume and check that uid
      999 can write it in the distroless image). Check this against `docs/plan/postgres.md`'s read paths.
- [x] **Result cap**: `PROXYDB_MAX_RESULT_MB` (`standard` from L0's
      histogram, D12; `small` 32).
      Bytes are counted while the result is collected (both engines), and
      collection stops with
      `ERR_SQL result exceeds 32 MiB; page it with LIMIT/OFFSET`. In a
      batch, the batch rolls back.
- [x] **Frame cap**: inbound `max_frame_length` set to
      `PROXYDB_MAX_FRAME_MB` (default 64, which is above the largest
      works-core migration script; check that first). `client.rs` gets the
      same cap (consumer `rev` bump).
- [x] **In-flight cap**: `PROXYDB_MAX_INFLIGHT` (`standard` 1024, `small`
      64), a global semaphore acquired before a request touches an engine.
      **`tx_query`, `tx_execute`, `commit_transaction` and
      `rollback_transaction` bypass it.** They never take a tenant lock,
      and if they had to wait for a permit we would rebuild the deadlock
      `serve_connection`'s comment describes: every permit held by requests
      waiting on a lock that only a starved transaction can release. A test
      fills the permits behind an open transaction and then commits it.
- [x] Postgres pools: an idle reaper (deadpool `retain` on a 60 s tick drops
      connections idle for more than `PROXYDB_PG_IDLE_SECS`). `small` pool
      maxima are 8 for writes and 4 for reads. Prune `tenant_permits` and
      `Fences` entries on the same tick.
- [x] `PROXYDB_PROFILE` (D2) and the §8 table in CLAUDE.md.
- [ ] Consumers: bump the `rev` everywhere (the CLAUDE.md table, kept
      identical), which also ships §0. **Waits for these PRs to merge**: a
      consumer can't pin a rev that is still on an unmerged branch.

Done 2026-12-14, with these changes from the list above:
- **One frame limit covers both directions.** tarpc's
  `LengthDelimitedCodec` applies `max_frame_length` to replies too, so a
  64 MiB request cap also cut every reply over 64 MiB. The bench caught it
  as a 200 MB result that broke its connection. The limit is now
  `frame_limit(request cap, result cap)`: at least twice the result cap
  plus 1 MiB, and off when there is no result cap (`standard` until D12).
  The result cap therefore counts a batch's results **together**.
- **The client keeps an unbounded frame**, for the same reason: capping
  what it reads would cap results.
- **The heap limit needs libsql to start first.** libsql asserts that
  SQLite wasn't initialised before it configured threading, and setting
  the limit initialises SQLite. So `set_sqlite_heap_limit` opens an
  in-memory database first. Called the obvious way, at boot, it would
  have panicked proxydb on its first tenant.
- **Postgres results stream** (`query_raw`), so the cap stops a big result
  before it is all in memory. `client.query` buffered every row first.
- The `standard` result cap stays off until D12's measurement.

Tests: `tests/limits.rs` (result cap on reads, batches, batch totals,
transactions; the in-flight cap with its transaction exemption, which
deadlocks under a mutation that removes the exemption; temp-file sorts),
`tests/sqlite_heap.rs` (66 MiB without the ceiling, under 16 MiB with an
8 MiB one), `tests/listen.rs` (frame cap; a near-cap reply fits),
max-open unit tests, `tuning` unit tests, and Postgres result cap and
reaping. Bench: `small` peaks at 55–60 MiB at 128 MiB / 0.5 vCPU and
refuses the 200 MB result. Read p99 is 45–63 ms against a 50 ms target
(`docs/bench.md`).

### L2: cheaper CPU per request

- [x] **mimalloc** as the global allocator (it builds static on musl). Bench
      it against musl and jemalloc in L0's harness, and keep whichever is
      lower on CPU *and* on `memory.peak`.
- [x] `[profile.release]`: `lto = "fat"`, `codegen-units = 1`. Keep
      `panic` as unwind: a panicking request must not take the process down.
- [x] Registry: cache "no row, file-backed" answers too, and invalidate in
      `provision`, at the end of an engine move, and in `evict`. Every
      writer of the registry is this process, so local invalidation is
      enough.
- [x] `PROXYDB_PG_REPLICA_POLL_MS` (`standard` 25, `small` 200). A slower
      poll means more fenced reads fall back to the primary; it never
      returns a stale read.
- [x] RPC spans at `debug` level (or `skip_all`) if L0 shows they cost.
- [x] **Lite image (D8).** A Cargo feature `postgres` (default on, inside
      `server`) gates `engine/postgres.rs`, the registry's Postgres side,
      the migrate binary and their dependencies. `PROXYDB_ENGINES=postgres`
      on a lite build refuses to boot with a plain message. The Dockerfile
      takes a build argument `FEATURES`; the release builds and pushes
      `:<ver>` and `:<ver>-lite`. `cargo test --no-default-features
      --features server` runs in the suite so the gate can't rot. L0's
      bench records the RSS and binary-size difference.
- [x] `PROXYDB_WORKER_THREADS` (default: `available_parallelism`, which
      respects cgroup quotas). `max_blocking_threads` comes from L3's
      connection cap instead of tokio's default of 512.

Done 2026-12-14, with these changes from the list above:
- **mimalloc is opt-in, not the default.** At 0.5 vCPU it was no faster
  than musl's malloc and held 100 MiB RSS against 61 MiB, or 63 MiB with
  `MIMALLOC_PURGE_DELAY=0`. jemalloc wasn't tried: nothing here is
  allocation-bound yet. Re-measure after L3, on more than one core.
- The build argument is `CARGO_FEATURES` (the whole flag string), and the
  feature list is `--no-default-features --features server`. The release
  pushing `:<ver>-lite` is the release's job, not this PR's.
- The registry cache drops an entry wherever a registry row is written
  (provision, Postgres home created or dropped, backend state, maintenance
  windows). `evict` closes a SQLite connection and decides nothing about
  the engine, so it doesn't need to.
- The per-request "request completed" line moved to debug with the spans.
- Measured: nothing past the noise (`docs/bench.md`). The lite image is
  17.7 MB against 19.6 MB, with the same RSS. The CPU lever is L3.

Tests: `tests/lite.rs` (the lite build serves SQLite and refuses the
Postgres-only calls with `ERR_VALIDATION`; it runs only under
`--no-default-features --features server`), the registry cache's
invalidation in `tests/maintenance.rs` (fails if `provision` stops
forgetting), and `tuning` unit tests for the new variables.

### L3: SQLite off the async workers, on libsql-rusqlite (D4)

- [x] Swap `libsql` (the async wrapper) for `libsql-rusqlite`. The pinned
      versions must share the same `libsql-ffi`, so the C core and the file
      format don't change. Open each connection with
      `Connection::open_with_flags`, apply the same PRAGMAs, and set every
      transaction to an explicit drop behaviour (no panicking rollback,
      §2a). `ProxyValue` ↔ `rusqlite::types::Value` mapping keeps today's
      Decimal → REAL rule.
- [x] Gate: `tests/sqlite_search.rs` (FTS5, vector type, functions, vector
      index, shadow-table names), `tests/migrate.rs`, `tests/snapshots.rs`,
      and works-core's `proxydb_backend` test against a local checkout.
      Then open a copy of every stack tenant file read-only and run
      `PRAGMA integrity_check` (on copies only: never the live files).
- [x] Every SQLite call (open, query/execute/batch/script, the tx steps,
      snapshot `VACUUM INTO`, checkpoints) runs in `spawn_blocking`. The
      whole statement runs inside the closure, including collecting its
      rows, so nothing crosses the thread boundary but the `ResultSet`.
      libsql's local futures finish without ever yielding, so
      With rusqlite (D4) the closure is plain sync code.
- [x] The blocking pool is bounded: `max_blocking_threads` =
      `PROXYDB_SQLITE_MAX_OPEN` + 4. One connection is used by only one
      thread at a time anyway (the tenant mutex), so more threads than
      connections buy nothing.
- [x] rusqlite's `prepare_cached` per connection, capacity
      `PROXYDB_SQLITE_STMT_CACHE` (default 64, `small` 32). Schema
      changes (`execute_script`) clear that tenant's cache.
- [x] Test: a deliberately slow tenant query (a recursive CTE) doesn't hold
      up another tenant's requests on a `worker_threads = 1` runtime.

Done 2026-12-14, with these changes from the list above:
- **No transaction objects.** Transactions are BEGIN IMMEDIATE / COMMIT /
  ROLLBACK sent on the connection, ended by `end_tx`. Nothing panics on
  Drop. A connection that can't be rolled back is **closed** (SQLite rolls
  the transaction back), not leaked, so a wedged tenant recovers at its
  next request instead of at the next restart.
- **`run` leaves every connection in autocommit.** If a call leaves a
  transaction open (a script that BEGINs and stops), it is rolled back.
  An interactive transaction dropped without an end is rolled back before
  its lock goes.
- **The old error wording is kept** (`sql_text`): works-core's ledger
  guards match inside ``SQLite failure: `…` ``.
- **The number of SQLite calls running at once is capped**
  (`PROXYDB_SQLITE_THREADS`, default the usable cores). The bench showed
  why: uncapped, parallel aggregates at 0.5 vCPU pushed read p99 from
  55 ms to 111–194 ms through CFS throttling. The slot is taken after the
  tenant lock, so a call waiting on a lock holds no slot.
  `max_blocking_threads` stays `max_open` + 8 and caps only the pool.
- The statement cache is also flushed after each `execute_script`.

Gate: `tests/sqlite_search.rs` (FTS5, vector type, vector index),
`tests/migrate.rs` and `tests/snapshots.rs` pass. works-core's
`proxydb_backend` passes against this branch (6/6, ledger triggers and
libsql vector search included). Copies of the 7 stack tenant files pass
`PRAGMA integrity_check` with the new engine (`tests/integrity.rs`,
ignored, pointed at a directory of copies). New tests: a slow query on one
tenant doesn't hold up another on a one-thread runtime (this fails when
SQLite runs inline), a dropped transaction rolls back and frees its
tenant, a script left in a transaction is rolled back, a cached statement
sees a schema change, and the error wording.

### L4: readers beside the writer (multi-connection SQLite, §5)

- [x] As designed in §5, behind `PROXYDB_SQLITE_READERS` (D5).

Done 2026-12-14, with these changes from §5:
- **When every reader is busy, the read goes to the writer** instead of
  waiting for a reader. It is never slower than before L4.
- **More falls back to the writer than §5 listed:** a read that names
  connection-scoped state (`last_insert_rowid()`, `changes()`, `temp.`)
  goes straight to the writer, and a reader's "no such table" (the
  writer's TEMP table) retries on the writer, as a `query_only` refusal
  does. works-core uses none of these today.
- **Found while testing: a reader's cached statement after another
  connection's ALTER.** SQLite prepares it again at its first step, so the
  result's shape now comes from the first row, not from the statement as
  prepared. Without that, `SELECT *` lost the new column.
- The open-tenant cap still counts tenants. A tenant's readers (at most
  R, with a small cache) close with it. `VACUUM INTO` snapshots stay on
  the writer.
- `SqliteOptions::default()` follows `PROXYDB_*`, so a server built
  without `with_tuning` (as tests build it) does too. The whole suite
  passes with `PROXYDB_SQLITE_READERS=2` and with 0. The one test that
  asserts a read *waits* for a transaction (the channel-deadlock guard in
  `tests/transactions.rs`) pins readers to 0.
- Metric `proxydb_sqlite_reads_total{on="reader|writer_after_reader|writer_readers_busy"}`.

Tests (`reader_tests`): a read during an open transaction answers with the
committed state (and, without readers, waits); a caller reads its own
writes; WITH…INSERT, a TEMP table and `last_insert_rowid()` run on the
writer (fails without the fallback); readers stay bounded and leave a
TRUNCATE checkpoint unblocked; a reader sees the writer's ALTER (fails
with the shape taken from the prepared statement). Bench: no gain at 0.5
vCPU, with a worse write tail (`docs/bench.md`).

### L5: more than one channel per client (§6)

- [x] As designed in §6. Client library only; consumers bump their `rev` (waits for these PRs to merge).

Done 2026-12-14, with these changes from §6:
- `Connection::connect_pool(addr, tls, k)`; `connect` is `k = 1`, so
  works-server's call is unchanged. Calls take a `Leased` client (counted
  busy until dropped) through `Connection::lease`; `client()` still hands
  out a plain `DatabaseProxyClient`.
- An interactive `Transaction` stays on the channel it began on. The
  server would let it move (`tx_sessions` is global, and a test commits
  on another channel than the one that began it), but nothing gains from
  moving it.
- When every channel is down, a call waits (up to 15 s) for the first to
  come back. The wait needs no futures crate in the client-only build.

Tests (`tests/channel_pool.rs`): three slow reads land one per channel
(`[1, 1, 1]`; picking the first live channel instead gives `[3, 0, 0]`);
with one channel down and undialable, 20 writes go through the other at
once, and the dead one redials when it may; with every channel down a
call waits for a redial; a transaction moves between channels.

### C: a commit key for batches (D9)

- [x] Appended to the trait (never inserted; mirror it in
      `sample/client/client.rs`): `execute_batch_keyed(tenant, statements,
      key)` and `commit_status(tenant, key) -> CommitStatus { Committed {
      at_ms } | Unknown }`. `execute_batch` itself stays as it is.
- [x] The key is written to `_proxydb_commits (key TEXT PRIMARY KEY,
      at_ms INTEGER)` as the **last statement inside the batch's own
      transaction**, so it exists exactly when the batch committed. The
      table is created on first use, on both engines, and `migrate`'s
      table copy skips it. If a key is used twice, the second batch fails
      with `ERR_SQL` and its rows are not written: a resend after an
      unknown outcome can't apply the batch twice.
- [x] A sweep deletes keys older than `PROXYDB_COMMIT_KEY_TTL_HOURS` (24).
      `commit_status` answers `Unknown` for a key it never saw *or* has
      already pruned, and says so in its doc comment.
- [x] Client: `ProxyClient::batch_keyed` makes a key (UUID v4). On a
      transport error it asks `commit_status` once the channel is back,
      and returns either the result or a clear "did not commit".
- [ ] works-core adopts it where an atomic batch must not run twice
      (journal posting, document numbering). That is works-core's own
      change, after this rev ships.
- [x] Tests: the key appears only on commit; a failed batch leaves no key;
      a duplicate key refuses the resend; pruning; a lost response
      resolved through `commit_status`.

Done 2026-12-14, with these changes from the list above:
- The column is `commit_key`, not `key`, and the table is created by the
  keyed batch itself (`CREATE TABLE IF NOT EXISTS`, the first of its extra
  statements) rather than once per tenant. It costs nothing when the table
  exists, and it follows the tenant across an engine move without a cache
  to invalidate. Writes are serialized per tenant on both engines, so two
  first batches can't race on it.
- **Pruning rides on keyed batches, not a sweep:** a tenant's keys older
  than the TTL are deleted inside its next keyed batch, at most once an
  hour per tenant. A tenant that stops sending keyed batches keeps its
  last day of keys, which is bounded and harmless.
- **`commit_status` runs as a one-statement batch**, so it waits for the
  tenant's writer. A batch whose caller vanished, still running on its
  blocking thread (L3) or holding its Postgres advisory lock, finishes
  before the answer: the status can't race the commit. On Postgres this
  also reads the primary, never a replica. A tenant in `read_only` is read
  directly.
- Errors count only the caller's statements ("statement 2 of 2"); a reused
  key is `ERR_SQL` "commit key … was already used".
- The client's key is 128 bits from the standard library's random hasher
  keys, so the client-only build gains no dependency.

Tests: `tests/commit_keys.rs` (the key appears only on commit, a failed
batch leaves none, a reused key refuses and writes nothing, bad keys,
pruning, and both lost-answer cases through a redialling `Connection`:
committed, and never ran), Postgres in `tests/postgres.rs`, and
`tests/migrate.rs` (a move ignores the table; fails if `copyable_tables`
stops skipping it).

### L6: several Postgres clusters (§7)

- [x] `PROXYDB_PG_CLUSTERS` and `PROXYDB_PG_PLACE` (`fewest` by default,
  or a cluster's name); a pin naming no configured cluster fails at boot.
- [x] Each cluster has its own primary pool, replicas, poller and fences
  (`PostgresEngine` per cluster, `TenantRef.cluster`); PROXYDB_PG_* tuning,
  the checkout timeout and the idle reaper apply to every one.
- [x] Provisioning creates the schema on the placed cluster; a move from
  SQLite goes there too.
- [x] Moving a tenant between clusters: `engine_preflight` /
  `engine_migrate` with target `postgres:<cluster>`.
- [x] A restart mid-move leaves the tenant where it was.

Done 2026-12-14, with these changes from §7:
- **The registry's own cluster is `default`, not `main`.** That is the
  `cluster` column's default since the Postgres phase, so every existing
  row already names it and nothing is migrated.
- **No `min_idle`**: deadpool opens no connection until one is asked for,
  so a configured but unused cluster holds none, and the L1 reaper closes
  what a burst opened.
- **A move between clusters** freezes the tenant (`migrating`: reads go
  on), builds the target schema works-core supplies, and streams each
  table with `COPY` from one REPEATABLE READ snapshot. It verifies each
  table on both sides (row count, and an order-free hash of the rows), then
  copies the sequences, views and triggers. Only a clean copy commits and
  flips `cluster`. Generated columns are left for the target to compute,
  and `_proxydb_commits` comes along (lean-runtime C). The preflight hash
  of a Postgres tenant is each table's count and hash.
- **The source schema is kept** after the flip, as a SQLite file is kept as
  `.db.migrated`, for a way back. A later move back to that cluster drops
  it first. Dropping it is an operator's step; there's no RPC for it yet.
- The function schema (`proxydb_fn`, the SQLite functions, pgvector) is
  created on every cluster's database (`CLUSTER_SQL`); the registry tables
  only on `default`.
- works-admin's move screen still sends `postgres` only. Offering
  `postgres:<cluster>` there is works-admin's change.

Tests (`tests/clusters.rs`, each cluster a database of its own): `fewest`
alternates default, b, default, b (always default when the comparison is
broken); a pin takes every tenant, and an unknown pin is refused; a tenant
on b is read, written, batched and transacted there, survives a restart,
and a proxydb without b refuses it by name (every tenant lands on default
when routing ignores the cluster); a move to default and back carries
2,500 rows, the generated column, the views, the commit key and the
identity sequence (fails as "UNIQUE constraint failed" without the
sequence copy); a stale preflight is refused; a move with a blocker
leaves the tenant on b, writable, with nothing on default; a move cut by a
restart is undone (fails when handled as a move from SQLite). The digest
itself: order-free, and a 0.01 change shows (`migrate_cluster::tests`).

### L7: a tenant on an external Postgres server (§7a)

- [x] `external_register` (check, or check and save), `external_status`,
  `external_remove`: admin callers, appended to the trait.
- [x] TLS required and verified against the customer's CA; plain text
  refused.
- [x] The URL sealed with `PROXYDB_SECRET_KEY` (AES-256-GCM); the row holds
  `login@host:port/db` for display.
- [x] No `CREATE ROLE`: the login owns the tenant's schema; no `SET ROLE`.
- [x] A small pool per external tenant, reaped as every other; a circuit
  breaker per external server.
- [x] Moves onto and off it through `engine_migrate`
  (`postgres:ext:<tenant>`), from SQLite or from our Postgres.
- [ ] works-admin: the registration screen, the `external_database`
  entitlement check (D10), the tenant shown as external, and skipping it
  in the snapshot sweep.
- [ ] works-core / works-server / works-ui: the catalogued sentence for
  "external database unreachable" and its banner (en, id).

Done in proxydb 2026-12-14, with these changes from §7a:
- **A CA is required**: verifying against public roots would need a
  root-store crate. A managed Postgres (RDS, Cloud SQL, Supabase…)
  publishes its CA bundle, and that is what the customer pastes.
- **The whole URL is sealed**, not the password alone, and there's no
  secret-file reference: one way to hold it. Rotating the password is
  `external_register` again. While the tenant lives there it may change
  only the credentials and CA; another host or database is a move.
- **`proxydb_fn` is created in their database**: the check requires that
  the login may create schemas in it, which the tenant's own schema needs
  anyway. Their `public` schema is left alone. pgvector is reported, and
  created if the login may.
- **The engine is built on first use**, from the registry. A proxydb
  boots whether or not customers' servers answer, and one without
  `PROXYDB_SECRET_KEY` fails only those tenants' requests, saying why.
- **The breaker**: 3 failed connects in a row open it for
  `PROXYDB_PG_EXTERNAL_BACKOFF_SECS` (30). While it is open, requests fail
  at once with `ERR_DB_CONNECT external database unreachable: <cause>`.
  Then one request tries again. Connects time out at 3 s, inside the 5 s
  checkout deadline.
- **`external_remove` leaves their schema**: after a move off, the data on
  their server is theirs to drop.
- `tenant_info`/`tenant_status` are unchanged on the wire. `external_status`
  is works-admin's view (server, version, pgvector, breaker, last error).

Tests (`tests/external.rs`, a TLS Postgres on :5437 and a login that owns
one database and nothing else):
- A check reports the version and saves nothing.
- These are refused, and nothing is saved: a certificate from another CA,
  a server without TLS (the test fails with `sslmode` prefer), a login
  that may not create schemas, and a CA that isn't PEM.
- A Postgres tenant moves onto its server and back:
  - another tenant's move there is refused;
  - the password is in neither column;
  - rows land in a schema the login owns, and writes, transactions and
    batches work there;
  - a restart finds the tenant again, and one without the key says why;
  - removing the registration is refused until the tenant has moved off.
- A SQLite tenant moves straight to its server.
- A server that stops letting us in fails only its tenant, and after 3
  tries fails it in under 50 ms naming the cause (fails with the breaker
  disabled); the neighbour is unaffected, and the tenant heals after the
  back-off.

Each test has a mutation that fails it: TLS not required, the breaker
never opening, `SET ROLE` on external, no ownership check, the URL stored
in clear. Sealing itself: `secret::tests`.

## 5. Multi-connection SQLite: readers beside the writer

**Today.** One `Connection` per tenant behind a `tokio::Mutex`. WAL mode is
already on, but proxydb can't use it: a read waits for any write on the
tenant, and for an entire interactive transaction.

**Proposed.** Each tenant has:

- **one writer**, exactly as today. `execute`, `execute_batch`,
  `execute_script` and `begin_transaction` use it, and an interactive
  transaction holds it for its life. The single-writer guarantee that
  works-core's numbering and ledger hash chain rely on is unchanged.
- **up to R readers**, opened lazily, each with `PRAGMA query_only = ON`
  and a smaller cache (`PROXYDB_SQLITE_READER_CACHE_KB`, `small` 512).
  `execute_query` goes to a reader when `translate::reads_only(sql)` says
  it reads (the same test the maintenance check and Postgres's
  `BEGIN READ ONLY` route already use). If the reader refuses the
  statement (`query_only` caught a write, as with
  `WITH … INSERT … RETURNING`), it runs again on the writer. This is the
  same pattern the Postgres engine uses with `READ ONLY`.

**Consistency.** A write RPC returns only after its COMMIT, and a WAL reader
that starts a statement after a commit sees that commit. So a caller that
writes and then reads sees its own write, with no fence needed (unlike a
Postgres replica). Reads inside an interactive transaction are `tx_query`,
which runs on the transaction's own writer connection and sees its
uncommitted rows, as today.

**What it costs.** Each connection carries its own page cache: shared-cache
mode is deprecated, and we don't use it. R = 2 on `small` adds roughly
1 MB per active tenant. The OS page cache serves the hot pages to every
connection, so a small per-connection cache doesn't mean cold reads. The
L1 open-connection cap counts readers, and readers are closed first.
Readers give parallelism only once L3 has moved SQLite onto blocking
threads; that's why L3 comes first.

**Checks.** A long interactive transaction no longer blocks another
caller's reads of that tenant (a test with a timeout). WAL checkpoints
still run: a reader that holds a snapshot open can stop a checkpoint from
truncating the WAL, and readers are released after each statement, never
held between RPCs. A `VACUUM INTO` snapshot uses a reader.

## 6. More than one channel per client

Today `client::Connection` is one TLS stream per service. Every call that
works-server makes shares that one stream's encode, decode and decrypt
task, and one large result delays every call queued behind it
(head-of-line blocking).

- `Connection::connect_pool(addr, tls, k)` dials `k` channels (default 1,
  so behaviour is unchanged) and each call takes the least-busy channel.
  Each channel is supervised and redialled on its own (today's
  `supervise`), and one channel going down never fails the calls on the
  others.
- An interactive transaction may move between channels: `tx_id` lives in
  the server's global `tx_sessions`, not in a channel, and a caller awaits
  each step before sending the next. A test commits on a different channel
  than the one that began the transaction.
- The read-retry rule stays as it is: reads are sent again once, and
  `execute`/`execute_script`/`begin` never are.
- This matters on multi-core hosts. On `small`, k stays 1: one more TLS
  session costs buffers and buys no parallelism on half a core.

## 7. Several Postgres clusters (L6, D6)

Today: one `PROXYDB_PG_PRIMARY_URL` plus its replicas. For more tenants
than one primary can hold, or to place a tenant near its region:

- `PROXYDB_PG_CLUSTERS="main=postgres://…|replicas=…;b=postgres://…"`. The
  registry (`proxydb.tenants`) gains `cluster text NOT NULL DEFAULT 'main'`
  and stays on `main`.
- Each cluster gets its own pools, poller, fences and advisory-lock space.
  `TenantRef` carries the cluster, and `PostgresEngine` becomes a map of
  them.
- A placement rule for new tenants (D11): `PROXYDB_PG_PLACE=fewest`
  (the default) picks the managed cluster with the fewest tenants, and
  `<name>` pins one. External clusters are never chosen.
  Moving a tenant between clusters reuses the `engine_migrate` job
  (pg → pg copy, read-only window, registry flip) and maintenance mode
  (§8b of `postgres.md`).
- For small nodes: pools start empty (`min_idle` 0) and the L1 reaper
  shrinks them, so a configured but idle cluster costs nothing.

This is the largest phase, and it touches the registry schema and
works-admin's move UI. In scope (D6). L7 builds on it.

## 7a. A tenant on an external Postgres server (L7, D7)

A customer runs their own Postgres, and that tenant's works-core database
lives there: our application, their server. It is a cluster we don't
manage, so it differs from L6's clusters in what we may assume:

| | Our cluster (L6) | External (L7) |
|---|---|---|
| Privileges | superuser-ish: `CREATE ROLE`, schemas, `proxydb_fn`, pgvector | **one login, owner of one database**, maybe nothing more |
| Tenants on it | many, one schema and role each | **one** (D7: their data on their server) |
| Network | private, low latency | the internet: **TLS required and verified**, latency counted |
| Replicas | ours, polled | none assumed; reads go to the primary |
| Availability | ours to fix | theirs: it can go away, and only that tenant may be affected |

Design:

- **Registration.** A works-admin call (admin caller only) takes a
  connection URL, a CA (or `verify-full` against public roots), and the
  tenant. proxydb checks it before saving: TLS verifies, the login can
  create a schema in its database, the server is Postgres ≥ 14, and
  whether pgvector is present (without it, knowledge search on that
  tenant is turned off, as when `PROXYDB_REQUIRE_PGVECTOR` is off). The
  check's report goes back to works-admin.
- **Isolation without `CREATE ROLE`.** The tenant's schema is created in
  *their* database and owned by their login. `SET LOCAL ROLE` is skipped:
  the login is the only user in the database, so there's no other tenant
  to wall off. `search_path` and the advisory-lock-per-write rule (single
  writer, §7 of `postgres.md`) stay. `proxydb_fn` helpers are created in
  that schema, or in `proxydb_fn` if the login may create it.
- **TLS.** The pools use `tokio_postgres::NoTls` today. External clusters
  connect with `tokio-postgres-rustls` (already a dependency), and plain
  text is refused. Our own clusters can take the same option.
- **Secrets.** The registry row doesn't hold the password in clear. It
  holds the URL without credentials plus a ciphertext sealed with
  `PROXYDB_SECRET_KEY` (AES-GCM), or a reference to a mounted secret file.
  Rotating it is another works-admin call. Secrets never appear in logs or
  in `tenant_info`.
- **Small footprint.** One pool per external tenant, `max` 2–4,
  `min_idle` 0, reaped by L1's idle reaper. An external tenant idle for a
  day costs nothing.
- **Failure stays with that tenant.** The checkout timeout from phase R,
  plus a per-cluster circuit breaker: after N connect failures in a row,
  requests fail fast with `ERR_DB_CONNECT external database unreachable`
  for a back-off period. One customer's dead server never ties up the
  shared runtime or another tenant's pool.
- **Getting there and back.** Moving a tenant onto or off an external
  server uses the `engine_migrate` job (SQLite → pg, or pg → pg from L6),
  with its read-only window and verification report. Moving *off* is how a
  customer leaves, or comes back to us.
- **What proxydb can't promise.** Backups, point-in-time recovery, and
  upgrades of their server are the customer's. works-admin shows the
  tenant as external, and the snapshot sweep skips it.

Product side (D10):

- **Entitlement.** works-account adds `external_database` to the signed
  entitlement document, for paid plans only. works-admin checks it before
  calling proxydb's registration, and refuses without it. If a plan
  lapses, the tenant keeps running on its server (we never strand data),
  but no new external tenant can be registered, and the move-off job
  stays available.
- **What the business sees.** The circuit breaker's
  `ERR_DB_CONNECT external database unreachable` (an existing prefix, so
  no contract change) becomes one more catalogued sentence in works-core.
  works-server's `Query.workspaceStatus` reports it as a state beside
  `read_only` and `offline`, and works-ui shows it in the same banner the
  maintenance windows use: "Your database server isn't reachable. Your
  data is safe on it; ask whoever runs it to check." Two locales, en and
  id.
- **Who owns it.** The customer owns their server. Our support covers
  proxydb's side (the connection, TLS, the breaker), and the add-on's
  terms say so. works-admin shows the tenant as external, with its last
  connect error, for whoever answers the ticket.

## 8. Configuration

| Var | `standard` | `small` | Phase |
|---|---|---|---|
| `PROXYDB_PROFILE` | `standard` | `small` | L1 |
| `PROXYDB_TLS_HANDSHAKE_TIMEOUT_SECS` | 10 | 10 | R |
| `PROXYDB_MAX_HANDSHAKES` | 64 | 16 | R |
| `PROXYDB_PG_CHECKOUT_TIMEOUT_MS` | 5000 | 5000 | R |
| `PROXYDB_COMMIT_KEY_TTL_HOURS` | 24 | 24 | C |
| `PROXYDB_SECRET_KEY` | — (required once an external tenant exists) | — | L7 |
| `PROXYDB_SQLITE_CACHE_KB` | 20000 | 2000 | L1 |
| `PROXYDB_SQLITE_HEAP_MB` | 0 (off) | 48 | L1 |
| `PROXYDB_SQLITE_MAX_OPEN` | 512 | 32 | L1 |
| `PROXYDB_IDLE_TIMEOUT_SECS` | 1800 | 300 | exists |
| `PROXYDB_MAX_RESULT_MB` | measured (D12) | 32 | L1 |
| `PROXYDB_MAX_FRAME_MB` | 64 | 64 | L1 |
| `PROXYDB_MAX_INFLIGHT` | 1024 | 64 | L1 |
| `PROXYDB_PG_WRITE_POOL_MAX` / `READ_POOL_MAX` | 32 / 32 | 8 / 4 | exists |
| `PROXYDB_PG_IDLE_SECS` | 300 | 60 | L1 |
| `PROXYDB_PG_REPLICA_POLL_MS` | 25 | 200 | L2 |
| `PROXYDB_WORKER_THREADS` | cores | cores | L2 |
| `PROXYDB_SQLITE_STMT_CACHE` | 64 | 32 | L3 |
| `PROXYDB_SQLITE_READERS` | 0 → 2 after soak | 2 | L4 |
| `PROXYDB_SQLITE_READER_CACHE_KB` | 2000 | 512 | L4 |

## 9. Risks

- **The in-flight cap could bring back the transaction deadlock.** The tx
  methods must bypass it; L1 has a test for exactly that.
- **The result cap breaks a caller that reads a huge table in one go**
  (exports, a migration's backfill). Before choosing the `standard` default,
  find the largest real result: L0 adds a `proxydb_result_bytes` histogram,
  and it should run on the stack for a few days.
- **Small caches mean more disk reads.** A cgroup counts the page cache
  toward its limit but reclaims it, so watch IO wait in the bench, not
  just RSS.
- **A reader can starve checkpoints**, letting the WAL grow without bound,
  if a reader ever holds a statement across RPCs. L4 forbids that and
  tests it.
- **`spawn_blocking` adds a thread hop to every call**, a few µs. On the
  `standard` profile it's a cost; it's paid for by not stalling the
  runtime. The L0 bench decides.
- **Spawning each request changes where a panic lands.** Today a panic
  stops everything, loudly. Afterwards it fails one call, quietly. That is
  why the counter exists; alert on it rather than letting it hide a real
  bug.
- **A checkout timeout turns slowness into errors.** 5 s is shorter than
  the caller's 10 s deadline, so works-core sees a proxydb error it can
  classify instead of a bare deadline. Check works-core's retry behaviour
  on `ERR_DB_CONNECT` before choosing the number, or a busy pool turns into
  a retry storm.
- **Consumer bumps.** L1's frame cap, L5, and the §0 fix reach nobody until
  works-server, works-consumer, works-agent, works-admin, works-payment,
  works-auction, works-storefront and works-core all move to the same `rev`.

## Questions

All questions were answered on 2026-12-14 and are recorded as D1–D12 in §3. None is open.
