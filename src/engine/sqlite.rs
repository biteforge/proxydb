// ---------------------------------------------------------
// The SQLite engine: one libsql file per tenant
// ---------------------------------------------------------
// `<data_dir>/<tenant_id>.db`, opened on first use and cached.
//
// Since lean-runtime L3 the engine speaks libsql-rusqlite (the synchronous
// API over the same libsql C core and file format, vectors included), and
// every SQLite call runs on a blocking thread, never on the async workers:
// a long `GROUP BY` on one tenant no longer stalls point reads on others.
// Transactions are plain BEGIN / COMMIT / ROLLBACK on the connection, so
// there is no transaction object whose Drop can panic (§2a).

use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dashmap::DashMap;
use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore};

use super::{Engine, EngineTx};
use super::too_large;
use super::translate::reads_only;
use crate::registry::TenantRef;
use crate::server::tuning::SqliteOptions;
use crate::util::now_millis;
use crate::{
    BatchResult, ExecuteResult, ProxyValue, ResultSet, ERR_DB_BUILD, ERR_SQL, ERR_TX_BEGIN, ERR_TX_COMMIT,
    ERR_TX_ROLLBACK,
};

fn to_value(v: &ProxyValue) -> Value {
    match v {
        ProxyValue::Null => Value::Null,
        ProxyValue::Integer(i) => Value::Integer(*i),
        ProxyValue::Real(f) => Value::Real(*f),
        ProxyValue::Text(s) => Value::Text(s.clone()),
        ProxyValue::Blob(b) => Value::Blob(b.clone()),
        // SQLite has no decimal type; its tenants keep REAL storage
        // (docs/plan/postgres.md §6a).
        ProxyValue::Decimal(d) => d.trim().parse().map_or_else(|_| Value::Text(d.clone()), Value::Real),
    }
}

fn from_value(v: Value) -> ProxyValue {
    match v {
        Value::Null => ProxyValue::Null,
        Value::Integer(i) => ProxyValue::Integer(i),
        Value::Real(f) => ProxyValue::Real(f),
        Value::Text(s) => ProxyValue::Text(s),
        Value::Blob(b) => ProxyValue::Blob(b),
    }
}

fn params(values: &[ProxyValue]) -> rusqlite::ParamsFromIter<Vec<Value>> {
    rusqlite::params_from_iter(values.iter().map(to_value).collect::<Vec<_>>())
}

// The wording libsql's async API used, which callers have seen since the
// start: `SQLite failure: `<message>``, and "Execute returned rows".
fn sql_text(e: &rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqliteFailure(_, Some(msg)) => format!("SQLite failure: `{msg}`"),
        rusqlite::Error::SqliteFailure(err, None) => format!("SQLite failure: `{err}`"),
        rusqlite::Error::ExecuteReturnedResults => "Execute returned rows".into(),
        other => other.to_string(),
    }
}

fn sql_err(e: rusqlite::Error) -> String {
    format!("{ERR_SQL}{}", sql_text(&e))
}

// ---------------------------------------------------------
// Per-tenant connection state
// ---------------------------------------------------------
// One cached `Connection` per tenant, guarded by a Mutex so a batch gets
// exclusive access to run BEGIN...COMMIT/ROLLBACK without another request
// interleaving on the same handle. `last_accessed` is used by the
// idle-eviction sweep.
enum TenantState {
    Empty,
    Ready(Box<Connection>),
}

struct TenantEntry {
    // Arc'd so a request can take an *owned* guard (`lock_owned()`), move it
    // to a blocking thread, and, for an interactive transaction, keep it
    // across the several round trips the transaction spans.
    state: Arc<Mutex<TenantState>>,
    last_accessed: AtomicU64,
    // Read-only connections beside the writer (lean-runtime L4, §5).
    readers: std::sync::Mutex<Readers>,
}

#[derive(Default)]
struct Readers {
    idle: Vec<Connection>,
    // Open readers, idle or in use.
    open: usize,
}

// A reader for one statement: one that was idle, or the right to open one.
enum Lease {
    Idle(Connection),
    Open,
}

impl TenantEntry {
    fn new() -> Self {
        TenantEntry {
            state: Arc::new(Mutex::new(TenantState::Empty)),
            last_accessed: AtomicU64::new(now_millis()),
            readers: std::sync::Mutex::new(Readers::default()),
        }
    }

    fn readers(&self) -> std::sync::MutexGuard<'_, Readers> {
        self.readers.lock().unwrap_or_else(|p| p.into_inner())
    }

    // None when `max` readers are all busy: the read goes to the writer.
    fn lease_reader(&self, max: usize) -> Option<Lease> {
        let mut r = self.readers();
        if let Some(c) = r.idle.pop() {
            return Some(Lease::Idle(c));
        }
        (r.open < max).then(|| {
            r.open += 1;
            Lease::Open
        })
    }

    fn return_reader(&self, conn: Option<Connection>) {
        let mut r = self.readers();
        match conn {
            Some(c) => r.idle.push(c),
            None => r.open -= 1,
        }
    }

    fn touch(&self) {
        self.last_accessed.store(now_millis(), Ordering::Relaxed);
    }
}

// What a blocking thread needs to open a tenant's connection.
#[derive(Clone)]
struct Opener {
    path: PathBuf,
    cache_kb: u64,
    temp_store_file: bool,
    // Prepared statements kept per connection (PROXYDB_SQLITE_STMT_CACHE).
    // works-core sends the same statements over and over; a hit skips
    // parsing and planning.
    stmt_cache: usize,
}

impl Opener {
    // The tenant's connection, opened and tuned on first use. Runs on a
    // blocking thread, under the tenant's lock.
    fn ready<'a>(&self, tenant_id: &str, state: &'a mut TenantState) -> Result<&'a mut Connection, String> {
        if let TenantState::Empty = state {
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX;
            let conn = Connection::open_with_flags(&self.path, flags).map_err(|e| format!("{ERR_DB_BUILD}{}", sql_text(&e)))?;
            conn.set_prepared_statement_cache_capacity(self.stmt_cache);
            // One round trip for every setting (lean-runtime L1):
            // - WAL: readers don't block the writer, nor it them.
            // - synchronous NORMAL: safe with WAL, far fewer fsyncs.
            // - temp_store: sorts and temporary indexes in RAM, or in files on
            //   the `small` profile, where a big sort must not eat the budget.
            // - cache_size: this connection's page cache (PROXYDB_SQLITE_CACHE_KB).
            // - busy_timeout: queue for 5 s on a busy file instead of failing.
            // - foreign_keys: off by default in SQLite and per connection, so
            //   this is the only place it can be set. Without it a declared
            //   FOREIGN KEY is inert. (T0.1; works-core and works-desktop do
            //   the same.)
            let settings = format!(
                "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA temp_store = {}; \
                 PRAGMA cache_size = -{}; PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON;",
                if self.temp_store_file { "FILE" } else { "MEMORY" },
                self.cache_kb.max(64)
            );
            if let Err(e) = conn.execute_batch(&settings) {
                tracing::warn!(tenant_id, error = %e, "failed to apply connection settings");
            }
            *state = TenantState::Ready(Box::new(conn));
        }
        match state {
            TenantState::Ready(conn) => Ok(conn),
            TenantState::Empty => unreachable!("opened above"),
        }
    }
}

impl Opener {
    // A read-only connection: `query_only` refuses any write, so a statement
    // that turns out to write fails here and runs again on the writer. The
    // file is never created by a reader (it exists, or reads go to the
    // writer), and its journal mode is the writer's WAL.
    fn reader(&self, cache_kb: u64) -> Result<Connection, String> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(&self.path, flags).map_err(|e| format!("{ERR_DB_BUILD}{}", sql_text(&e)))?;
        conn.set_prepared_statement_cache_capacity(self.stmt_cache);
        conn.execute_batch(&format!(
            "PRAGMA query_only = ON; PRAGMA cache_size = -{}; PRAGMA temp_store = {}; PRAGMA busy_timeout = 5000;",
            cache_kb.max(64),
            if self.temp_store_file { "FILE" } else { "MEMORY" },
        ))
        .map_err(|e| format!("{ERR_DB_BUILD}{}", sql_text(&e)))?;
        Ok(conn)
    }
}

// What a reader made of a statement.
enum ReaderOutcome {
    Done(Result<ResultSet, String>),
    // Run it on the writer: the readers were busy, or the statement turned
    // out to need the writer (it writes, or names the writer's TEMP table).
    UseWriter,
}

// Statements whose answer belongs to one connection: on a reader they would
// answer for the reader. They stay on the writer.
fn connection_scoped(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    ["last_insert_rowid", "changes(", "total_changes", "temp.", "sqlite_temp_master", "sqlite_temp_schema"]
        .iter()
        .any(|w| lower.contains(w))
}

// The reader can't run it, but the writer can.
fn needs_writer(e: &rusqlite::Error) -> bool {
    match e {
        rusqlite::Error::SqliteFailure(f, msg) => {
            f.code == rusqlite::ErrorCode::ReadOnly || msg.as_deref().is_some_and(|m| m.starts_with("no such table"))
        }
        _ => false,
    }
}

// Runs `f` on a blocking thread once one of the `slots` is free. A panic in
// it is an error for this request only, as on the async side (phase R).
async fn blocking<R: Send + 'static>(
    slots: &Arc<Semaphore>,
    f: impl FnOnce() -> Result<R, String> + Send + 'static,
) -> Result<R, String> {
    let slot = match slots.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            let _waiting = SqliteQueued::start();
            slots.clone().acquire_owned().await.map_err(|e| format!("{ERR_SQL}{e}"))?
        }
    };
    let f = move || {
        let _slot = slot;
        f()
    };
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(e) => Err(format!("{ERR_SQL}the SQLite call failed: {e}")),
    }
}

// Requests waiting for a SQLite slot (`proxydb_sqlite_queued`).
struct SqliteQueued;

impl SqliteQueued {
    fn start() -> Self {
        metrics::gauge!("proxydb_sqlite_queued").increment(1.0);
        SqliteQueued
    }
}

impl Drop for SqliteQueued {
    fn drop(&mut self) {
        metrics::gauge!("proxydb_sqlite_queued").decrement(1.0);
    }
}

// How many SQLite calls may run at once: PROXYDB_SQLITE_THREADS, or one per
// core the process may use (`available_parallelism` reads the cgroup quota,
// so half a vCPU is one).
fn slot_count(threads: usize) -> usize {
    if threads > 0 {
        threads
    } else {
        std::thread::available_parallelism().map_or(1, |n| n.get())
    }
}

pub(crate) struct SqliteEngine {
    data_dir: PathBuf,
    // Bounds the SQLite calls running at once (lean-runtime L3). Taken after
    // the tenant's lock, held only while a call runs: a transaction between
    // calls holds none.
    slots: Arc<Semaphore>,
    connection_cache: Arc<DashMap<String, Arc<TenantEntry>>>,
    // What ends a transaction that must be undone. Always ROLLBACK, except
    // in the unit tests that make it fail on purpose (see `end_tx`).
    rollback_sql: &'static str,
    opts: SqliteOptions,
}

impl SqliteEngine {
    // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
    pub(crate) fn new(data_dir: PathBuf) -> Self {
        SqliteEngine {
            data_dir,
            slots: Arc::new(Semaphore::new(slot_count(0))),
            connection_cache: Arc::new(DashMap::new()),
            rollback_sql: "ROLLBACK",
            opts: SqliteOptions::default(),
        }
    }

    pub(crate) fn set_options(&mut self, opts: SqliteOptions) {
        self.slots = Arc::new(Semaphore::new(slot_count(opts.threads)));
        self.opts = opts;
    }

    pub(crate) fn cached_tenant_count(&self) -> usize {
        self.connection_cache.len()
    }

    // Drops tenant entries idle longer than `idle_timeout`, returning how
    // many were evicted. In-flight requests are unaffected: each holds its
    // own `Arc<TenantEntry>` clone independent of the map, so the underlying
    // connection isn't actually closed until every clone is dropped.
    pub(crate) fn evict_idle(&self, idle_timeout: Duration) -> usize {
        let cutoff = now_millis().saturating_sub(idle_timeout.as_millis() as u64);
        let before = self.connection_cache.len();
        self.connection_cache
            .retain(|_, entry| entry.last_accessed.load(Ordering::Relaxed) > cutoff);
        before - self.connection_cache.len()
    }

    // Best-effort WAL checkpoint on every cached tenant connection, run
    // during graceful shutdown so committed data is flushed out of the WAL
    // file into the main database file before the process exits.
    pub(crate) async fn checkpoint_all(&self) {
        let tenants: Vec<String> = self.connection_cache.iter().map(|e| e.key().clone()).collect();
        for tenant in tenants {
            let result = self
                .run(&tenant, |conn| {
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())).map_err(sql_err)
                })
                .await;
            if let Err(e) = result {
                tracing::warn!(tenant_id = %tenant, error = %e, "WAL checkpoint failed");
            }
        }
    }

    // A consistent copy of every tenant file changed since its last copy,
    // into `dir` (works-storefront docs/plan/web-builder-to-nine.md N0.2).
    // Taken by this process, on the tenant's own connection under its lock,
    // with `VACUUM INTO`: nothing outside proxydb ever opens a live tenant
    // file, which is how files were corrupted before. A copy is written to
    // `<tenant>.db.part` and renamed, so `dir` only ever holds whole copies.
    // Returns (copied, unchanged, failures).
    pub(crate) async fn snapshot_changed(&self, dir: &Path) -> (usize, usize, Vec<(String, String)>) {
        let (mut copied, mut unchanged, mut failed) = (0, 0, Vec::new());
        let Ok(files) = std::fs::read_dir(&self.data_dir) else {
            return (0, 0, vec![("*".into(), format!("cannot read {}", self.data_dir.display()))]);
        };
        let mtime = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
        for f in files.flatten() {
            let path = f.path();
            let Some(tenant) = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_suffix(".db")).map(str::to_string) else {
                continue;
            };
            if tenant.is_empty() || tenant.starts_with('.') {
                continue;
            }
            let wal = self.data_dir.join(format!("{tenant}.db-wal"));
            let changed_at = [mtime(&path), mtime(&wal)].into_iter().flatten().max();
            let dst = dir.join(format!("{tenant}.db"));
            if let (Some(c), Some(d)) = (changed_at, mtime(&dst)) {
                if d >= c {
                    unchanged += 1;
                    continue;
                }
            }
            let part = dir.join(format!("{tenant}.db.part"));
            let _ = std::fs::remove_file(&part);
            let target = part.to_string_lossy().replace('\'', "''");
            let result = self
                .run(&tenant, move |conn| conn.execute_batch(&format!("VACUUM INTO '{target}'")).map_err(sql_err))
                .await;
            match result.and_then(|()| std::fs::rename(&part, &dst).map_err(|e| e.to_string())) {
                Ok(()) => copied += 1,
                Err(e) => {
                    let _ = std::fs::remove_file(&part);
                    failed.push((tenant, e));
                }
            }
        }
        (copied, unchanged, failed)
    }

    // Whether a tenant's file exists, without creating it.
    pub(crate) fn has_file(&self, tenant_id: &str) -> bool {
        self.db_path(tenant_id).exists()
    }

    /// Drops the tenant's cached connection, so its file can be renamed.
    pub(crate) fn evict(&self, tenant_id: &str) {
        self.connection_cache.remove(tenant_id);
    }

    pub(crate) fn db_path(&self, tenant_id: &str) -> PathBuf {
        self.data_dir.join(format!("{tenant_id}.db"))
    }

    fn tenant_entry(&self, tenant_id: &str) -> Arc<TenantEntry> {
        if let Some(e) = self.connection_cache.get(tenant_id) {
            return e.clone();
        }
        let entry = self
            .connection_cache
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(TenantEntry::new()))
            .clone();
        self.enforce_max_open(tenant_id);
        entry
    }

    // Keeps at most `max_open` tenants cached by closing the least recently
    // used ones that are idle (lean-runtime L1). A tenant is idle when nobody
    // holds its entry (no request in progress) and its lock is free (no
    // transaction open). The check runs inside `remove_if`, under the map
    // shard's lock, which `tenant_entry` also needs to hand the entry out,
    // so a tenant can't be picked up between the check and the removal. If
    // every tenant is busy the cap is exceeded rather than anyone waiting.
    fn enforce_max_open(&self, just_opened: &str) {
        let max = self.opts.max_open;
        if max == 0 || self.connection_cache.len() <= max {
            return;
        }
        let mut idle: Vec<(u64, String)> = self
            .connection_cache
            .iter()
            .filter(|e| e.key() != just_opened)
            .map(|e| (e.value().last_accessed.load(Ordering::Relaxed), e.key().clone()))
            .collect();
        idle.sort_unstable();
        let mut evicted = 0u64;
        for (_, key) in idle {
            if self.connection_cache.len() <= max {
                break;
            }
            let removed = self
                .connection_cache
                .remove_if(&key, |_, e| Arc::strong_count(e) == 1 && e.state.try_lock().is_ok())
                .is_some();
            evicted += u64::from(removed);
        }
        if evicted > 0 {
            metrics::counter!("proxydb_connections_evicted_total", "reason" => "max_open").increment(evicted);
        }
        if self.connection_cache.len() > max {
            metrics::counter!("proxydb_max_open_exceeded_total").increment(1);
        }
    }

    fn opener(&self, tenant_id: &str) -> Opener {
        Opener {
            path: self.db_path(tenant_id),
            cache_kb: self.opts.cache_kb,
            temp_store_file: self.opts.temp_store_file,
            stmt_cache: self.opts.stmt_cache,
        }
    }

    // Runs `f` on the tenant's connection, on a blocking thread, under the
    // tenant's lock. If `f` leaves a transaction open (a failed statement
    // mid-batch, a script that BEGINs and stops), it is rolled back, and a
    // connection that cannot be rolled back is closed: whatever happens in
    // `f`, the next request finds the connection in autocommit. A request
    // whose caller gives up still runs to the end, under the lock.
    async fn run<R: Send + 'static>(
        &self,
        tenant_id: &str,
        f: impl FnOnce(&mut Connection) -> Result<R, String> + Send + 'static,
    ) -> Result<R, String> {
        let entry = self.tenant_entry(tenant_id);
        let guard = entry.state.clone().lock_owned().await;
        let opener = self.opener(tenant_id);
        let rollback_sql = self.rollback_sql;
        let id = tenant_id.to_string();
        let result = blocking(&self.slots, move || {
            let mut guard = guard;
            let conn = opener.ready(&id, &mut guard)?;
            let out = std::panic::catch_unwind(AssertUnwindSafe(|| f(&mut *conn)));
            let clean = conn.is_autocommit() || matches!(end_tx(conn, rollback_sql, rollback_sql), Ok(()) | Err((_, TxEnd::Clean)));
            if !clean || out.is_err() {
                wedged(&id, &mut guard, "the connection was left inside a transaction");
            }
            out.unwrap_or_else(|_| Err(format!("{ERR_SQL}the SQLite call panicked")))
        })
        .await;
        if result.is_ok() {
            entry.touch();
        }
        result
    }

    // Runs a read on one of the tenant's readers, never waiting for the
    // writer (lean-runtime L4). A WAL reader that starts after a commit
    // sees it, so a caller that wrote and then reads sees its own write.
    // The reader goes back to the pool from the blocking thread itself, so
    // a caller that gives up doesn't lose it.
    async fn read_on_reader(&self, tenant_id: &str, sql: &str, values: &[ProxyValue]) -> ReaderOutcome {
        let entry = self.tenant_entry(tenant_id);
        let Some(lease) = entry.lease_reader(self.opts.readers) else {
            metrics::counter!("proxydb_sqlite_reads_total", "on" => "writer_readers_busy").increment(1);
            return ReaderOutcome::UseWriter;
        };
        let (opener, cache_kb, max) = (self.opener(tenant_id), self.opts.reader_cache_kb, self.opts.max_result_bytes);
        let (sql, values, held) = (sql.to_string(), values.to_vec(), entry.clone());
        let outcome = blocking(&self.slots, move || {
            let conn = match lease {
                Lease::Idle(c) => c,
                Lease::Open => match opener.reader(cache_kb) {
                    Ok(c) => c,
                    Err(e) => {
                        held.return_reader(None);
                        tracing::warn!(error = %e, "opening a reader failed; reading on the writer");
                        return Ok(ReaderOutcome::UseWriter);
                    }
                },
            };
            let out = std::panic::catch_unwind(AssertUnwindSafe(|| query_rows_raw(&conn, &sql, &values, max, 0)));
            // A reader holds no snapshot between statements: nothing may be
            // left open on it, or it would hold back checkpoints.
            let reusable = out.is_ok() && conn.is_autocommit();
            held.return_reader(reusable.then_some(conn));
            Ok(match out {
                Ok(Ok(rs)) => ReaderOutcome::Done(Ok(rs)),
                Ok(Err(RowsError::TooLarge(m))) => ReaderOutcome::Done(Err(m)),
                Ok(Err(RowsError::Sql(e))) if needs_writer(&e) => ReaderOutcome::UseWriter,
                Ok(Err(RowsError::Sql(e))) => ReaderOutcome::Done(Err(sql_err(e))),
                Err(_) => ReaderOutcome::Done(Err(format!("{ERR_SQL}the SQLite call panicked"))),
            })
        })
        .await
        .unwrap_or_else(|e| ReaderOutcome::Done(Err(e)));
        let on = match &outcome {
            ReaderOutcome::Done(_) => "reader",
            ReaderOutcome::UseWriter => "writer_after_reader",
        };
        metrics::counter!("proxydb_sqlite_reads_total", "on" => on).increment(1);
        if matches!(outcome, ReaderOutcome::Done(Ok(_))) {
            entry.touch();
        }
        outcome
    }
}

// ---------------------------------------------------------
// Ending a transaction
// ---------------------------------------------------------
pub(crate) enum TxEnd {
    // The connection is back in autocommit: nothing of the transaction is
    // left, and the connection can be used again.
    Clean,
    // The transaction could not be rolled back, and the connection must not
    // be used again: the caller closes it (`wedged`). Carries the last
    // rollback error.
    Wedged(String),
}

const ROLLBACK_ATTEMPTS: u32 = 3;

// Runs `sql` (COMMIT or ROLLBACK) to end the connection's transaction. Ok
// when it succeeded. When it failed, the error and whether the connection is
// clean: SQLite may already have rolled back by itself (it does for some
// errors at COMMIT), otherwise `rollback_sql` is tried a few times. Runs on a
// blocking thread, so the pauses between attempts are plain sleeps.
pub(crate) fn end_tx(conn: &Connection, sql: &str, rollback_sql: &str) -> Result<(), (String, TxEnd)> {
    let first = conn.execute_batch(sql);
    if conn.is_autocommit() {
        return first.map_err(|e| (sql_text(&e), TxEnd::Clean));
    }
    let err = match first {
        Ok(()) => format!("the transaction is still open after {sql}"),
        Err(e) => sql_text(&e),
    };
    let mut last = String::new();
    for attempt in 0..ROLLBACK_ATTEMPTS {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(50 * u64::from(attempt)));
        }
        match conn.execute_batch(rollback_sql) {
            Ok(()) if conn.is_autocommit() => return Err((err, TxEnd::Clean)),
            Ok(()) => last = "the transaction is still open after ROLLBACK".into(),
            Err(e) => last = sql_text(&e),
        }
    }
    Err((err, TxEnd::Wedged(last)))
}

// A tenant whose transaction could not be rolled back: its connection is
// closed, which makes SQLite roll the transaction back (or recover it from
// the WAL at the next open), and the next request opens a new one. If even
// closing fails, the connection is leaked rather than used again.
fn wedged(tenant_id: &str, state: &mut TenantState, rollback_err: &str) {
    if let TenantState::Ready(conn) = std::mem::replace(state, TenantState::Empty) {
        if let Err((conn, e)) = conn.close() {
            tracing::error!(tenant_id, error = %e, "closing an abandoned connection failed; it is leaked");
            std::mem::forget(conn);
        }
    }
    metrics::counter!("proxydb_sqlite_wedged_total").increment(1);
    tracing::error!(tenant_id, error = rollback_err, "a transaction could not be rolled back; its connection was closed");
}

// Runs one statement and drains its rows into the wire ResultSet shape.
// Stops with an error once the rows, plus `used` bytes already collected by
// earlier statements of the same batch, pass `max_bytes` (0 = no cap),
// counted as `ResultSet::approx_bytes` counts them (lean-runtime L1). The
// whole reply must fit too: the listener's frame limit is derived from this
// cap.
//
// An error while stepping is the statement's own failure: a constraint hit
// by an INSERT, a trigger's RAISE, a runtime error mid-scan. It fails the
// statement; it never ends the rows early as a success.
fn query_rows(conn: &Connection, sql: &str, values: &[ProxyValue], max_bytes: usize, used: usize) -> Result<ResultSet, String> {
    query_rows_raw(conn, sql, values, max_bytes, used).map_err(|e| match e {
        RowsError::Sql(e) => sql_err(e),
        RowsError::TooLarge(m) => m,
    })
}

enum RowsError {
    Sql(rusqlite::Error),
    TooLarge(String),
}

fn query_rows_raw(conn: &Connection, sql: &str, values: &[ProxyValue], max_bytes: usize, used: usize) -> Result<ResultSet, RowsError> {
    let mut stmt = conn.prepare_cached(sql).map_err(RowsError::Sql)?;
    let mut rows = stmt.query(params(values)).map_err(RowsError::Sql)?;
    let mut result_rows = Vec::new();
    let mut bytes = used;
    // The shape comes from the first row, not the prepared statement: a
    // cached statement whose table another connection altered is prepared
    // again by SQLite at its first step, and only then has the new columns.
    // Column names only when there is a row, as the engine always answered.
    let mut col_count = 0;
    let mut columns = Vec::new();
    while let Some(row) = rows.next().map_err(RowsError::Sql)? {
        if result_rows.is_empty() {
            let stmt = row.as_ref();
            col_count = stmt.column_count();
            columns = stmt.column_names().into_iter().map(str::to_string).collect();
        }
        let mut row_data = Vec::with_capacity(col_count);
        for i in 0..col_count {
            let v = from_value(row.get::<_, Value>(i).unwrap_or(Value::Null));
            bytes += v.approx_bytes();
            row_data.push(v);
        }
        result_rows.push(row_data);
        if max_bytes > 0 && bytes > max_bytes {
            return Err(RowsError::TooLarge(too_large(max_bytes)));
        }
    }
    Ok(ResultSet { columns, rows: result_rows })
}

fn execute_one(conn: &Connection, sql: &str, values: &[ProxyValue]) -> Result<ExecuteResult, String> {
    let mut stmt = conn.prepare_cached(sql).map_err(sql_err)?;
    let rows_affected = stmt.execute(params(values)).map_err(sql_err)? as u64;
    Ok(ExecuteResult { rows_affected, last_insert_rowid: conn.last_insert_rowid() })
}

#[async_trait]
impl Engine for SqliteEngine {
    async fn query(&self, t: &TenantRef, sql: &str, values: &[ProxyValue]) -> Result<ResultSet, String> {
        if self.opts.readers > 0 && reads_only(sql) && !connection_scoped(sql) && self.has_file(&t.id) {
            if let ReaderOutcome::Done(r) = self.read_on_reader(&t.id, sql, values).await {
                return r;
            }
        }
        let (sql, values, max) = (sql.to_string(), values.to_vec(), self.opts.max_result_bytes);
        self.run(&t.id, move |conn| query_rows(conn, &sql, &values, max, 0)).await
    }

    async fn execute(&self, t: &TenantRef, sql: &str, values: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let (sql, values) = (sql.to_string(), values.to_vec());
        self.run(&t.id, move |conn| execute_one(conn, &sql, &values)).await
    }

    async fn batch(&self, t: &TenantRef, statements: &[(String, Vec<ProxyValue>)]) -> Result<BatchResult, String> {
        let statements = statements.to_vec();
        let (max, rollback_sql) = (self.opts.max_result_bytes, self.rollback_sql);
        let entry = self.tenant_entry(&t.id);
        let guard = entry.state.clone().lock_owned().await;
        let opener = self.opener(&t.id);
        let id = t.id.clone();
        let result = blocking(&self.slots, move || {
            let mut guard = guard;
            let conn = opener.ready(&id, &mut guard)?;
            conn.execute_batch("BEGIN IMMEDIATE").map_err(|e| format!("{ERR_TX_BEGIN}{}", sql_text(&e)))?;
            let n = statements.len();
            let mut results = Vec::with_capacity(n);
            let mut used = 0usize;
            let mut failure = None;
            for (i, (sql, values)) in statements.iter().enumerate() {
                match query_rows(conn, sql, values, max, used) {
                    Ok(rs) => {
                        used += rs.approx_bytes();
                        results.push(rs);
                    }
                    Err(e) => {
                        failure = Some((i, e));
                        break;
                    }
                }
            }
            if let Some((i, stmt_err)) = failure {
                return match end_tx(conn, rollback_sql, rollback_sql) {
                    Ok(()) | Err((_, TxEnd::Clean)) => Err(format!("{stmt_err} (statement {} of {n})", i + 1)),
                    Err((_, TxEnd::Wedged(rollback_err))) => {
                        wedged(&id, &mut guard, &rollback_err);
                        Err(format!("{stmt_err} (statement {} of {n}); Rollback Error: {rollback_err}", i + 1))
                    }
                };
            }
            match end_tx(conn, "COMMIT", rollback_sql) {
                Ok(()) => Ok(BatchResult { results }),
                Err((e, TxEnd::Clean)) => {
                    tracing::error!(error = %e, "batch commit failed after all statements succeeded");
                    Err(format!("{ERR_TX_COMMIT}{e}"))
                }
                Err((e, TxEnd::Wedged(rollback_err))) => {
                    tracing::error!(error = %e, "batch commit failed after all statements succeeded");
                    wedged(&id, &mut guard, &rollback_err);
                    Err(format!("{ERR_TX_COMMIT}{e}; Rollback Error: {rollback_err}"))
                }
            }
        })
        .await;
        if result.is_ok() {
            entry.touch();
        }
        result
    }

    async fn script(&self, t: &TenantRef, sql: &str) -> Result<(), String> {
        let sql = sql.to_string();
        // A script is usually a migration: drop the prepared statements,
        // whose plans may name what it changed. (SQLite would re-prepare
        // them anyway; this frees them now.)
        self.run(&t.id, move |conn| {
            let r = conn.execute_batch(&sql).map_err(sql_err);
            conn.flush_prepared_statement_cache();
            r
        })
        .await
    }

    async fn begin(&self, t: &TenantRef) -> Result<Box<dyn EngineTx>, String> {
        let entry = self.tenant_entry(&t.id);
        // The guard outlives this call: it lives inside the transaction, which
        // spans however many tx_query/tx_execute calls the caller makes next.
        let guard = entry.state.clone().lock_owned().await;
        let opener = self.opener(&t.id);
        let id = t.id.clone();
        let guard = blocking(&self.slots, move || {
            let mut guard = guard;
            let conn = opener.ready(&id, &mut guard)?;
            conn.execute_batch("BEGIN IMMEDIATE").map_err(|e| format!("{ERR_TX_BEGIN}{}", sql_text(&e)))?;
            Ok(guard)
        })
        .await?;
        entry.touch();
        Ok(Box::new(SqliteTx {
            slots: self.slots.clone(),
            slot: Arc::new(std::sync::Mutex::new(Some(guard))),
            max_result_bytes: self.opts.max_result_bytes,
            tenant_id: t.id.clone(),
            rollback_sql: self.rollback_sql,
        }))
    }
}

// An open transaction holds the tenant's lock for its whole life: that is
// what makes tx_query/tx_execute exclusive against every other request on
// the tenant. The guard sits in `slot`, which each call locks on its
// blocking thread, so a call whose caller gives up still finishes with the
// guard back in place. Commit and rollback take it out.
struct SqliteTx {
    slots: Arc<Semaphore>,
    slot: Arc<std::sync::Mutex<Option<OwnedMutexGuard<TenantState>>>>,
    max_result_bytes: usize,
    tenant_id: String,
    rollback_sql: &'static str,
}

type Slot = Arc<std::sync::Mutex<Option<OwnedMutexGuard<TenantState>>>>;

fn take_guard(slot: &Slot) -> Option<OwnedMutexGuard<TenantState>> {
    slot.lock().unwrap_or_else(|p| p.into_inner()).take()
}

impl SqliteTx {
    async fn call<R: Send + 'static>(&self, f: impl FnOnce(&Connection) -> Result<R, String> + Send + 'static) -> Result<R, String> {
        let slot = self.slot.clone();
        blocking(&self.slots, move || {
            let mut held = slot.lock().unwrap_or_else(|p| p.into_inner());
            match held.as_deref_mut() {
                Some(TenantState::Ready(conn)) => f(conn),
                _ => Err(format!("{ERR_SQL}the transaction is over")),
            }
        })
        .await
    }

    // Ends the transaction with `sql` and releases the tenant. When it could
    // not be rolled back, the connection is closed before the lock goes.
    async fn end(&self, sql: &'static str, prefix: &'static str) -> Result<(), String> {
        let (slot, rollback_sql, id) = (self.slot.clone(), self.rollback_sql, self.tenant_id.clone());
        blocking(&self.slots, move || {
            let Some(mut guard) = take_guard(&slot) else {
                return Err(format!("{prefix}the transaction is over"));
            };
            let TenantState::Ready(conn) = &mut *guard else {
                return Err(format!("{prefix}the transaction is over"));
            };
            match end_tx(conn, sql, rollback_sql) {
                Ok(()) => Ok(()),
                Err((e, TxEnd::Clean)) => Err(format!("{prefix}{e}")),
                Err((e, TxEnd::Wedged(rollback_err))) => {
                    wedged(&id, &mut guard, &rollback_err);
                    Err(format!("{prefix}{e}; Rollback Error: {rollback_err}"))
                }
            }
        })
        .await
    }
}

// A transaction dropped without commit or rollback (its session went away)
// is rolled back before its lock is released, on a blocking thread.
impl Drop for SqliteTx {
    fn drop(&mut self) {
        let Some(mut guard) = take_guard(&self.slot) else { return };
        let (rollback_sql, id) = (self.rollback_sql, std::mem::take(&mut self.tenant_id));
        let mut undo = move || {
            if let TenantState::Ready(conn) = &mut *guard {
                if !conn.is_autocommit() {
                    if let Err((_, TxEnd::Wedged(e))) = end_tx(conn, rollback_sql, rollback_sql) {
                        wedged(&id, &mut guard, &e);
                    }
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn_blocking(undo)),
            Err(_) => undo(),
        }
    }
}

#[async_trait]
impl EngineTx for SqliteTx {
    async fn query(&self, sql: &str, values: &[ProxyValue]) -> Result<ResultSet, String> {
        let (sql, values, max) = (sql.to_string(), values.to_vec(), self.max_result_bytes);
        self.call(move |conn| query_rows(conn, &sql, &values, max, 0)).await
    }

    async fn execute(&self, sql: &str, values: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let (sql, values) = (sql.to_string(), values.to_vec());
        self.call(move |conn| execute_one(conn, &sql, &values)).await
    }

    async fn commit(self: Box<Self>) -> Result<(), String> {
        self.end("COMMIT", ERR_TX_COMMIT).await
    }

    async fn rollback(self: Box<Self>) -> Result<(), String> {
        self.end(self.rollback_sql, ERR_TX_ROLLBACK).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::Registry;

    // An engine whose ROLLBACK always fails: the path a disk-full or I/O
    // error takes, which libsql's own rollback-on-drop turns into a panic.
    fn engine_with_failing_rollback(dir: &Path) -> SqliteEngine {
        SqliteEngine { rollback_sql: "ROLLBACK TO no_such_savepoint", ..SqliteEngine::new(dir.to_path_buf()) }
    }

    async fn setup(engine: &SqliteEngine, t: &TenantRef) {
        engine.script(t, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE);").await.unwrap();
    }

    async fn count(engine: &SqliteEngine, t: &TenantRef) -> i64 {
        let rs = engine.query(t, "SELECT count(*) FROM t", &[]).await.unwrap();
        match rs.rows[0][0] {
            ProxyValue::Integer(n) => n,
            ref other => panic!("count is {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_rollback_that_fails_abandons_the_connection_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_with_failing_rollback(dir.path());
        let t = Registry::sqlite_ref("tenant");
        setup(&engine, &t).await;

        let tx = engine.begin(&t).await.unwrap();
        tx.execute("INSERT INTO t (name) VALUES ('uncommitted')", &[]).await.unwrap();
        let err = tx.rollback().await.expect_err("the rollback is made to fail");
        assert!(err.starts_with(ERR_TX_ROLLBACK) && err.contains("Rollback Error"), "{err}");

        // A fresh connection, which never sees the abandoned transaction's row.
        assert_eq!(count(&engine, &t).await, 0);
    }

    #[tokio::test]
    async fn a_batch_whose_rollback_fails_reports_it_and_the_tenant_still_reads() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_with_failing_rollback(dir.path());
        let t = Registry::sqlite_ref("tenant");
        setup(&engine, &t).await;

        let err = engine
            .batch(
                &t,
                &[
                    ("INSERT INTO t (name) VALUES ('a')".into(), vec![]),
                    ("INSERT INTO t (name) VALUES ('a')".into(), vec![]),
                ],
            )
            .await
            .expect_err("the duplicate fails the batch");
        assert!(err.contains("UNIQUE") && err.contains("Rollback Error"), "{err}");
        assert_eq!(count(&engine, &t).await, 0);
    }

    #[tokio::test]
    async fn a_commit_that_fails_leaves_the_tenant_clean() {
        let dir = tempfile::tempdir().unwrap();
        let engine = SqliteEngine::new(dir.path().to_path_buf());
        let t = Registry::sqlite_ref("tenant");
        // A deferred foreign key is checked only at COMMIT, so COMMIT fails
        // and SQLite leaves the transaction open for us to roll back.
        engine
            .script(
                &t,
                "CREATE TABLE p (id INTEGER PRIMARY KEY);
                 CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE,
                                 p INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);",
            )
            .await
            .unwrap();

        let tx = engine.begin(&t).await.unwrap();
        tx.execute("INSERT INTO t (name, p) VALUES ('orphan', 99)", &[]).await.unwrap();
        let err = tx.commit().await.expect_err("the deferred foreign key fails the commit");
        assert!(err.starts_with(ERR_TX_COMMIT) && err.contains("FOREIGN KEY"), "{err}");
        assert!(!err.contains("Rollback Error"), "the rollback should have worked: {err}");

        let err = engine
            .batch(&t, &[("INSERT INTO t (name, p) VALUES ('orphan', 99)".into(), vec![])])
            .await
            .expect_err("same at a batch's commit");
        assert!(err.starts_with(ERR_TX_COMMIT), "{err}");

        // Clean: nothing landed, and the same connection writes and commits.
        assert_eq!(count(&engine, &t).await, 0);
        engine.execute(&t, "INSERT INTO t (name) VALUES ('fine')", &[]).await.unwrap();
        let tx = engine.begin(&t).await.unwrap();
        tx.execute("INSERT INTO t (name) VALUES ('fine too')", &[]).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(count(&engine, &t).await, 2);
    }
}

#[cfg(test)]
mod blocking_tests {
    use super::*;
    use crate::registry::Registry;
    use std::time::Instant;

    // One async worker, as `#[tokio::test]` gives: with SQLite on that worker
    // (before L3), the point read below waited for the whole slow query.
    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_query_on_one_tenant_does_not_hold_up_another() {
        let dir = tempfile::tempdir().unwrap();
        let e = Arc::new(SqliteEngine::new(dir.path().to_path_buf()));
        let (a, b) = (Registry::sqlite_ref("a"), Registry::sqlite_ref("b"));
        e.query(&b, "SELECT 1", &[]).await.unwrap();
        let slow = {
            let e = e.clone();
            tokio::spawn(async move {
                let start = Instant::now();
                e.query(&a, "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 3000000) SELECT sum(i) FROM r", &[])
                    .await
                    .unwrap();
                start.elapsed()
            })
        };
        // Timed from before the pause: on one thread a blocking slow query
        // would run during it, and the read would wait for it there.
        let start = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        e.query(&b, "SELECT 1", &[]).await.unwrap();
        let point = start.elapsed();
        let slow = slow.await.unwrap();
        assert!(slow > Duration::from_millis(200), "the slow query is slow: {slow:?}");
        assert!(point * 4 < slow, "the point read took {point:?}, the slow query {slow:?}");
    }

    #[tokio::test]
    async fn a_dropped_transaction_is_rolled_back_and_frees_the_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let e = SqliteEngine::new(dir.path().to_path_buf());
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER)").await.unwrap();
        let tx = e.begin(&t).await.unwrap();
        tx.execute("INSERT INTO n VALUES (1)", &[]).await.unwrap();
        drop(tx);
        let rs = e.query(&t, "SELECT count(*) FROM n", &[]).await.unwrap();
        assert_eq!(rs.rows[0][0], ProxyValue::Integer(0));
        e.execute(&t, "INSERT INTO n VALUES (2)", &[]).await.expect("the tenant writes again");
    }

    #[tokio::test]
    async fn a_script_that_leaves_a_transaction_open_is_rolled_back() {
        let dir = tempfile::tempdir().unwrap();
        let e = SqliteEngine::new(dir.path().to_path_buf());
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER)").await.unwrap();
        e.script(&t, "BEGIN; INSERT INTO n VALUES (1);").await.unwrap();
        let rs = e.query(&t, "SELECT count(*) FROM n", &[]).await.unwrap();
        assert_eq!(rs.rows[0][0], ProxyValue::Integer(0), "the unfinished transaction did not stay open");
        let tx = e.begin(&t).await.expect("BEGIN works: the connection is in autocommit");
        tx.rollback().await.unwrap();
    }

    // A statement prepared (and cached) before a migration answers with the
    // new shape after it.
    #[tokio::test]
    async fn a_cached_statement_sees_a_schema_change() {
        let dir = tempfile::tempdir().unwrap();
        let e = SqliteEngine::new(dir.path().to_path_buf());
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1);").await.unwrap();
        assert_eq!(e.query(&t, "SELECT * FROM n", &[]).await.unwrap().columns, vec!["v"]);
        e.script(&t, "ALTER TABLE n ADD COLUMN w TEXT DEFAULT 'x'").await.unwrap();
        let rs = e.query(&t, "SELECT * FROM n", &[]).await.unwrap();
        assert_eq!(rs.columns, vec!["v", "w"]);
        assert_eq!(rs.rows[0][1], ProxyValue::Text("x".into()));
    }

    // The wording callers have always seen (works-core matches inside it).
    #[tokio::test]
    async fn errors_keep_the_old_wording() {
        let dir = tempfile::tempdir().unwrap();
        let e = SqliteEngine::new(dir.path().to_path_buf());
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER UNIQUE); INSERT INTO n VALUES (1);").await.unwrap();
        let err = e.execute(&t, "INSERT INTO n VALUES (1)", &[]).await.unwrap_err();
        assert_eq!(err, format!("{ERR_SQL}SQLite failure: `UNIQUE constraint failed: n.v`"));
        let err = e.execute(&t, "SELECT 1", &[]).await.unwrap_err();
        assert_eq!(err, format!("{ERR_SQL}Execute returned rows"));
        let rs = e.query(&t, "SELECT v FROM n WHERE v > 5", &[]).await.unwrap();
        assert!(rs.columns.is_empty() && rs.rows.is_empty(), "no rows, no column names, as before");
    }
}

#[cfg(test)]
mod reader_tests {
    use super::*;
    use crate::registry::Registry;

    fn engine(dir: &Path, readers: usize) -> SqliteEngine {
        let mut e = SqliteEngine::new(dir.to_path_buf());
        e.set_options(SqliteOptions { readers, threads: 4, ..SqliteOptions::default() });
        e
    }

    async fn n(e: &SqliteEngine, t: &TenantRef, sql: &str) -> i64 {
        match e.query(t, sql, &[]).await.unwrap().rows[0][0] {
            ProxyValue::Integer(n) => n,
            ref v => panic!("{v:?}"),
        }
    }

    // The point of readers: an open transaction holds the writer, and
    // another caller's read of the tenant still answers.
    #[tokio::test]
    async fn a_read_does_not_wait_for_an_open_transaction() {
        for readers in [2, 0] {
            let dir = tempfile::tempdir().unwrap();
            let e = engine(dir.path(), readers);
            let t = Registry::sqlite_ref("t");
            e.script(&t, "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1);").await.unwrap();
            let tx = e.begin(&t).await.unwrap();
            tx.execute("INSERT INTO n VALUES (2)", &[]).await.unwrap();
            let read = tokio::time::timeout(Duration::from_millis(500), e.query(&t, "SELECT count(*) FROM n", &[])).await;
            if readers > 0 {
                let rs = read.expect("answered while the transaction is open").unwrap();
                assert_eq!(rs.rows[0][0], ProxyValue::Integer(1), "the committed state, not the open transaction's");
            } else {
                assert!(read.is_err(), "without readers the read waits for the writer");
            }
            tx.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_caller_reads_its_own_write() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 2);
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER)").await.unwrap();
        for i in 1..=20 {
            e.execute(&t, "INSERT INTO n VALUES (1)", &[]).await.unwrap();
            assert_eq!(n(&e, &t, "SELECT count(*) FROM n").await, i);
        }
        assert!(e.tenant_entry("t").readers().open >= 1, "the reads went to a reader");
    }

    #[tokio::test]
    async fn what_a_reader_cannot_answer_runs_on_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 2);
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER)").await.unwrap();
        // Looks like a read, writes: query_only refuses it, the writer runs it.
        let rs = e.query(&t, "WITH x(v) AS (VALUES (7)) INSERT INTO n SELECT v FROM x RETURNING v", &[]).await.unwrap();
        assert_eq!(rs.rows, vec![vec![ProxyValue::Integer(7)]]);
        // The writer's own TEMP table and rowid.
        e.script(&t, "CREATE TEMP TABLE scratch (x INTEGER); INSERT INTO scratch VALUES (5);").await.unwrap();
        assert_eq!(n(&e, &t, "SELECT x FROM scratch").await, 5);
        e.execute(&t, "INSERT INTO n VALUES (8)", &[]).await.unwrap();
        assert_eq!(n(&e, &t, "SELECT last_insert_rowid()").await, 2);
        // A real error is still an error.
        let err = e.query(&t, "SELECT nope FROM n", &[]).await.unwrap_err();
        assert!(err.contains("no such column"), "{err}");
    }

    // A reader's cached statement, after the writer altered its table:
    // SQLite prepares it again at its first step, and the answer has the
    // new columns.
    #[tokio::test]
    async fn a_reader_sees_a_schema_change_made_on_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 1);
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1);").await.unwrap();
        assert_eq!(e.query(&t, "SELECT * FROM n", &[]).await.unwrap().columns, vec!["v"]);
        assert_eq!(e.tenant_entry("t").readers().open, 1, "that read was a reader's");
        e.script(&t, "ALTER TABLE n ADD COLUMN w TEXT DEFAULT 'x'").await.unwrap();
        let rs = e.query(&t, "SELECT * FROM n", &[]).await.unwrap();
        assert_eq!(rs.columns, vec!["v", "w"]);
        assert_eq!(rs.rows[0], vec![ProxyValue::Integer(1), ProxyValue::Text("x".into())]);
    }

    #[tokio::test]
    async fn readers_are_bounded_and_hold_back_no_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let e = Arc::new(engine(dir.path(), 2));
        let t = Registry::sqlite_ref("t");
        e.script(&t, "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1);").await.unwrap();
        let reads: Vec<_> = (0..16)
            .map(|_| {
                let (e, t) = (e.clone(), t.clone());
                tokio::spawn(async move {
                    e.query(&t, "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 50000) SELECT count(*) FROM r", &[])
                        .await
                        .unwrap()
                })
            })
            .collect();
        for r in reads {
            r.await.unwrap();
        }
        let r = e.tenant_entry("t").readers().open;
        assert!((1..=2).contains(&r), "{r} readers open");
        // A TRUNCATE checkpoint finds no reader holding a snapshot (busy = 0).
        e.execute(&t, "INSERT INTO n VALUES (2)", &[]).await.unwrap();
        let busy = e
            .run("t", |c| c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get::<_, i64>(0)).map_err(sql_err))
            .await
            .unwrap();
        assert_eq!(busy, 0);
    }
}

#[cfg(test)]
mod max_open_tests {
    use super::*;
    use crate::registry::Registry;

    fn engine(dir: &Path, max_open: usize) -> SqliteEngine {
        let mut e = SqliteEngine::new(dir.to_path_buf());
        e.set_options(SqliteOptions { max_open, ..SqliteOptions::default() });
        e
    }

    async fn touch(e: &SqliteEngine, t: &str) {
        e.query(&Registry::sqlite_ref(t), "SELECT 1", &[]).await.unwrap();
        // last_accessed has millisecond resolution.
        tokio::time::sleep(Duration::from_millis(3)).await;
    }

    #[tokio::test]
    async fn the_least_recently_used_idle_tenants_are_closed_past_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 3);
        for t in ["a", "b", "c"] {
            touch(&e, t).await;
        }
        touch(&e, "a").await; // b is now the oldest
        touch(&e, "d").await;
        assert_eq!(e.cached_tenant_count(), 3);
        assert!(!e.connection_cache.contains_key("b"), "the least recently used goes first");
        assert!(e.connection_cache.contains_key("a") && e.connection_cache.contains_key("d"));
    }

    #[tokio::test]
    async fn a_tenant_with_an_open_transaction_is_never_closed() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 1);
        let a = Registry::sqlite_ref("a");
        e.script(&a, "CREATE TABLE t (x INTEGER)").await.unwrap();
        let tx = e.begin(&a).await.unwrap();
        tx.execute("INSERT INTO t VALUES (1)", &[]).await.unwrap();

        // Over the cap, but `a` is busy: the cap is exceeded, not enforced on it.
        touch(&e, "b").await;
        assert!(e.connection_cache.contains_key("a"));
        tx.commit().await.unwrap();
        let rs = e.query(&a, "SELECT count(*) FROM t", &[]).await.unwrap();
        assert!(matches!(rs.rows[0][0], ProxyValue::Integer(1)));

        // Idle again, it goes when the next tenant opens.
        touch(&e, "a").await;
        touch(&e, "c").await;
        assert_eq!(e.cached_tenant_count(), 1);
        assert!(e.connection_cache.contains_key("c"));
    }

    #[tokio::test]
    async fn a_closed_tenant_reopens_with_its_data() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path(), 1);
        let a = Registry::sqlite_ref("a");
        e.script(&a, "CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (7);").await.unwrap();
        touch(&e, "b").await;
        assert!(!e.connection_cache.contains_key("a"));
        let rs = e.query(&a, "SELECT x FROM t", &[]).await.unwrap();
        assert!(matches!(rs.rows[0][0], ProxyValue::Integer(7)));
    }
}
