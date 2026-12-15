// ---------------------------------------------------------
// The SQLite engine: one libsql file per tenant
// ---------------------------------------------------------
// `<data_dir>/<tenant_id>.db`, opened on first use and cached. This is the
// engine proxydb has always had, moved here from lib.rs unchanged in
// behaviour (docs/plan/postgres.md Phase 0).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dashmap::DashMap;
use libsql::{Builder, Connection, Transaction, TransactionBehavior, Value};
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::{Engine, EngineTx};
use super::too_large;
use crate::registry::TenantRef;
use crate::server::tuning::SqliteOptions;
use crate::util::now_millis;
use crate::{
    BatchResult, ExecuteResult, ProxyValue, ResultSet, ERR_DB_BUILD, ERR_DB_CONNECT, ERR_SQL, ERR_TX_BEGIN,
    ERR_TX_COMMIT, ERR_TX_ROLLBACK,
};

impl From<&ProxyValue> for Value {
    fn from(v: &ProxyValue) -> Self {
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
}

impl From<Value> for ProxyValue {
    fn from(v: Value) -> Self {
        match v {
            Value::Null => ProxyValue::Null,
            Value::Integer(i) => ProxyValue::Integer(i),
            Value::Real(f) => ProxyValue::Real(f),
            Value::Text(s) => ProxyValue::Text(s),
            Value::Blob(b) => ProxyValue::Blob(b),
        }
    }
}

fn to_libsql_params(params: &[ProxyValue]) -> Vec<Value> {
    params.iter().map(Value::from).collect()
}

// ---------------------------------------------------------
// Per-tenant connection state
// ---------------------------------------------------------
// One shared, cached `Connection` per tenant, guarded by a Mutex so a batch
// gets exclusive access to run BEGIN...COMMIT/ROLLBACK without another
// concurrent request interleaving on the same handle. `last_accessed` is used
// by the idle-eviction sweep.
enum TenantState {
    Empty,
    Ready(Connection),
}

struct TenantEntry {
    // Arc'd so begin can take an *owned* lock guard (`lock_owned()`) that
    // outlives a single RPC call and is stashed inside the transaction across
    // the several round-trips an interactive transaction spans.
    state: Arc<Mutex<TenantState>>,
    last_accessed: AtomicU64,
}

impl TenantEntry {
    fn new() -> Self {
        TenantEntry {
            state: Arc::new(Mutex::new(TenantState::Empty)),
            last_accessed: AtomicU64::new(now_millis()),
        }
    }

    fn touch(&self) {
        self.last_accessed.store(now_millis(), Ordering::Relaxed);
    }
}

pub(crate) struct SqliteEngine {
    data_dir: PathBuf,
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
            connection_cache: Arc::new(DashMap::new()),
            rollback_sql: "ROLLBACK",
            opts: SqliteOptions::default(),
        }
    }

    pub(crate) fn set_options(&mut self, opts: SqliteOptions) {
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
        for entry in self.connection_cache.iter() {
            let guard = entry.value().state.lock().await;
            if let TenantState::Ready(conn) = &*guard {
                apply_pragma(conn, entry.key(), "PRAGMA wal_checkpoint(TRUNCATE);").await;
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
            let entry = self.tenant_entry(&tenant);
            let result = async {
                let mut guard = entry.state.lock().await;
                let conn = self.get_or_open_connection(&tenant, &mut guard).await?;
                let target = part.to_string_lossy().replace('\'', "''");
                conn.execute(&format!("VACUUM INTO '{target}'"), ()).await.map_err(|e| format!("{ERR_SQL}{e}"))?;
                Ok::<(), String>(())
            }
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

    // Returns the tenant's cached connection, opening + PRAGMA-tuning a new
    // one on first access. Caller must already hold the tenant's state lock.
    async fn get_or_open_connection(&self, tenant_id: &str, state: &mut TenantState) -> Result<Connection, String> {
        if let TenantState::Ready(conn) = state {
            return Ok(conn.clone());
        }

        let db = Builder::new_local(&self.db_path(tenant_id))
            .build()
            .await
            .map_err(|e| format!("{ERR_DB_BUILD}{e}"))?;

        let new_conn = db.connect().map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;

        // One round trip for every setting (lean-runtime L1):
        // - WAL: readers don't block the writer, nor it them.
        // - synchronous NORMAL: safe with WAL, far fewer fsyncs.
        // - temp_store: sorts and temporary indexes in RAM, or in files on the
        //   `small` profile, where a big sort must not eat the budget.
        // - cache_size: this connection's page cache (PROXYDB_SQLITE_CACHE_KB).
        // - busy_timeout: queue for 5 s on a busy file instead of failing.
        // - foreign_keys: off by default in SQLite and per connection, so this
        //   is the only place it can be set. Without it a declared FOREIGN KEY
        //   is inert. (T0.1; works-core and works-desktop do the same.)
        let settings = format!(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA temp_store = {}; \
             PRAGMA cache_size = -{}; PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON;",
            if self.opts.temp_store_file { "FILE" } else { "MEMORY" },
            self.opts.cache_kb.max(64)
        );
        if let Err(e) = new_conn.execute_batch(&settings).await {
            tracing::warn!(tenant_id, error = %e, "failed to apply connection settings");
        }

        *state = TenantState::Ready(new_conn.clone());
        Ok(new_conn)
    }

    // Rolls back a failed batch. If the rollback fails too, the connection
    // may still be inside the transaction, so the tenant's state is reset:
    // the next request opens a fresh connection (see `end_tx`).
    #[allow(clippy::too_many_arguments)]
    async fn abort_batch(
        &self,
        tx: Transaction,
        state: &mut TenantState,
        entry: &Arc<TenantEntry>,
        tenant_id: &str,
        failed_index: usize,
        total: usize,
        stmt_err: String,
    ) -> Result<BatchResult, String> {
        match end_tx(tx, self.rollback_sql, self.rollback_sql).await {
            Ok(()) | Err((_, TxEnd::Clean)) => {
                entry.touch();
                Err(format!("{stmt_err} (statement {} of {total})", failed_index + 1))
            }
            Err((_, TxEnd::Wedged(rollback_err))) => {
                wedged(tenant_id, state, &rollback_err);
                Err(format!(
                    "{stmt_err} (statement {} of {total}); Rollback Error: {rollback_err}",
                    failed_index + 1
                ))
            }
        }
    }
}

// ---------------------------------------------------------
// Ending a transaction
// ---------------------------------------------------------
// libsql's `Transaction::commit`/`rollback` consume the transaction, and when
// the statement fails, dropping it runs libsql's own rollback with
// `.unwrap()` (libsql 0.9.30 local/transaction.rs): a ROLLBACK that fails too
// (disk full, an I/O error) panics. So proxydb sends COMMIT and ROLLBACK
// itself, and lets the transaction drop only once the connection is back in
// autocommit, where that Drop does nothing.
pub(crate) enum TxEnd {
    // The connection is back in autocommit: nothing of the transaction is
    // left, and the connection can be used again.
    Clean,
    // The transaction could not be rolled back. It has been leaked rather
    // than dropped (dropping it would panic), and the connection must not be
    // used again. Carries the last rollback error.
    Wedged(String),
}

const ROLLBACK_ATTEMPTS: u32 = 3;

// Runs `sql` (COMMIT or ROLLBACK) to end `tx`. Ok when it succeeded. When it
// failed, the error and whether the connection is clean: SQLite may already
// have rolled back by itself (it does for some errors at COMMIT), otherwise
// `rollback_sql` is tried a few times.
pub(crate) async fn end_tx(tx: Transaction, sql: &str, rollback_sql: &str) -> Result<(), (String, TxEnd)> {
    let first = tx.execute(sql, ()).await;
    if tx.is_autocommit() {
        return first.map(|_| ()).map_err(|e| (e.to_string(), TxEnd::Clean));
    }
    let err = match first {
        Ok(_) => format!("the transaction is still open after {sql}"),
        Err(e) => e.to_string(),
    };
    let mut last = String::new();
    for attempt in 0..ROLLBACK_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(50 * u64::from(attempt))).await;
        }
        match tx.execute(rollback_sql, ()).await {
            Ok(_) if tx.is_autocommit() => return Err((err, TxEnd::Clean)),
            Ok(_) => last = "the transaction is still open after ROLLBACK".into(),
            Err(e) => last = e.to_string(),
        }
    }
    std::mem::forget(tx);
    Err((err, TxEnd::Wedged(last)))
}

// A tenant whose transaction could not be rolled back: its connection is
// dropped from the cache entry, so the next request opens a new one. The
// leaked transaction still holds the file's write lock until the process
// restarts, so writes to this tenant fail with a busy error until then:
// loud, and confined to one tenant, where the panic took down every tenant.
fn wedged(tenant_id: &str, state: &mut TenantState, rollback_err: &str) {
    *state = TenantState::Empty;
    metrics::counter!("proxydb_sqlite_wedged_total").increment(1);
    tracing::error!(
        tenant_id,
        error = rollback_err,
        "a transaction could not be rolled back; its connection is abandoned and writes to this tenant \
         will fail until proxydb restarts"
    );
}

// Runs a PRAGMA via `query` rather than `execute`: several PRAGMAs (e.g.
// journal_mode, busy_timeout, wal_checkpoint) return their resulting value
// as a result row even when used in "set" form, and `execute` errors with
// "Execute returned rows" if used on them instead.
async fn apply_pragma(conn: &Connection, tenant_id: &str, sql: &str) {
    match conn.query(sql, ()).await {
        Ok(mut rows) => {
            if let Err(e) = rows.next().await {
                tracing::warn!(tenant_id, pragma = sql, error = %e, "failed reading pragma result");
            }
        }
        Err(e) => {
            tracing::warn!(tenant_id, pragma = sql, error = %e, "failed to apply pragma")
        }
    }
}

// Drains a `libsql::Rows` cursor into the wire ResultSet shape.
// Stops with an error once the rows, plus `used` bytes already collected by
// earlier statements of the same batch, pass `max_bytes` (0 = no cap),
// counted as `ResultSet::approx_bytes` counts them (lean-runtime L1). The
// whole reply must fit too: the listener's frame limit is derived from this
// cap.
async fn collect_result_set(mut rows: libsql::Rows, max_bytes: usize, used: usize) -> Result<ResultSet, String> {
    let mut columns = Vec::new();
    let mut result_rows = Vec::new();
    let mut is_first = true;
    let mut bytes = used;

    // An error while stepping is the statement's own failure: a constraint
    // hit by an INSERT, a trigger's RAISE, a runtime error mid-scan. libsql
    // runs nothing until the first `next()`, so ending the loop on it (as
    // `while let Ok(Some(row))` did) answered a failed write with an empty
    // success, and a batch went on to commit the statements around it.
    while let Some(row) = rows.next().await.map_err(|e| format!("{ERR_SQL}{e}"))? {
        let col_count = row.column_count() as usize;

        // Extract column names ONLY on the first row
        if is_first {
            columns.reserve(col_count);
            for i in 0..col_count as i32 {
                columns.push(row.column_name(i).unwrap_or("").to_string());
            }
            is_first = false;
        }

        // SPEED UPGRADE: Pre-allocate the exact capacity to prevent memory resizing!
        let mut row_data = Vec::with_capacity(col_count);
        for i in 0..col_count as i32 {
            let v = ProxyValue::from(row.get_value(i).unwrap_or(Value::Null));
            bytes += v.approx_bytes();
            row_data.push(v);
        }
        result_rows.push(row_data);
        if max_bytes > 0 && bytes > max_bytes {
            return Err(too_large(max_bytes));
        }
    }

    Ok(ResultSet {
        columns,
        rows: result_rows,
    })
}

#[async_trait]
impl Engine for SqliteEngine {
    async fn query(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        let tenant_id = t.id.as_str();
        let entry = self.tenant_entry(tenant_id);
        let mut guard = entry.state.lock().await;
        let conn = self.get_or_open_connection(tenant_id, &mut guard).await?;

        let rows = conn
            .query(sql, to_libsql_params(params))
            .await
            .map_err(|e| format!("{ERR_SQL}{e}"))?;

        let result = collect_result_set(rows, self.opts.max_result_bytes, 0).await?;
        entry.touch();
        Ok(result)
    }

    async fn execute(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let tenant_id = t.id.as_str();
        let entry = self.tenant_entry(tenant_id);
        let mut guard = entry.state.lock().await;
        let conn = self.get_or_open_connection(tenant_id, &mut guard).await?;

        let rows_affected = conn
            .execute(sql, to_libsql_params(params))
            .await
            .map_err(|e| format!("{ERR_SQL}{e}"))?;
        let last_insert_rowid = conn.last_insert_rowid();

        entry.touch();
        Ok(ExecuteResult {
            rows_affected,
            last_insert_rowid,
        })
    }

    async fn batch(&self, t: &TenantRef, statements: &[(String, Vec<ProxyValue>)]) -> Result<BatchResult, String> {
        let tenant_id = t.id.as_str();
        let entry = self.tenant_entry(tenant_id);
        let mut guard = entry.state.lock().await;
        let conn = self.get_or_open_connection(tenant_id, &mut guard).await?;

        // `libsql::Transaction` does NOT auto-rollback on Drop, so every exit
        // path below must explicitly commit or rollback — an early `?` return
        // would otherwise leave this cached, shared connection stuck inside
        // an open BEGIN forever.
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| format!("{ERR_TX_BEGIN}{e}"))?;

        let n = statements.len();
        let mut results = Vec::with_capacity(n);
        let mut failure: Option<(usize, String)> = None;
        let mut used = 0usize;
        for (i, (sql, params)) in statements.iter().enumerate() {
            match tx.query(sql, to_libsql_params(params)).await {
                Ok(rows) => match collect_result_set(rows, self.opts.max_result_bytes, used).await {
                    Ok(result_set) => {
                        used += result_set.approx_bytes();
                        results.push(result_set);
                    }
                    Err(e) => {
                        failure = Some((i, e));
                        break;
                    }
                },
                Err(e) => {
                    failure = Some((i, format!("{ERR_SQL}{e}")));
                    break;
                }
            }
        }

        if let Some((i, stmt_err)) = failure {
            return self.abort_batch(tx, &mut guard, &entry, tenant_id, i, n, stmt_err).await;
        }

        if let Err((e, end)) = end_tx(tx, "COMMIT", self.rollback_sql).await {
            tracing::error!(error = %e, "batch commit failed after all statements succeeded");
            if let TxEnd::Wedged(rollback_err) = end {
                wedged(tenant_id, &mut guard, &rollback_err);
                return Err(format!("{ERR_TX_COMMIT}{e}; Rollback Error: {rollback_err}"));
            }
            return Err(format!("{ERR_TX_COMMIT}{e}"));
        }

        entry.touch();
        Ok(BatchResult { results })
    }

    async fn script(&self, t: &TenantRef, sql: &str) -> Result<(), String> {
        let tenant_id = t.id.as_str();
        let entry = self.tenant_entry(tenant_id);
        let mut guard = entry.state.lock().await;
        let conn = self.get_or_open_connection(tenant_id, &mut guard).await?;

        conn.execute_batch(sql).await.map_err(|e| format!("{ERR_SQL}{e}"))?;

        entry.touch();
        Ok(())
    }

    async fn begin(&self, t: &TenantRef) -> Result<Box<dyn EngineTx>, String> {
        let tenant_id = t.id.as_str();
        let entry = self.tenant_entry(tenant_id);
        // Owned guard (vs. entry.state.lock() elsewhere): this one has to
        // outlive the current RPC call and live inside the transaction, since
        // the transaction it protects spans however many tx_query/tx_execute
        // calls the caller makes next.
        let mut guard = entry.state.clone().lock_owned().await;
        let conn = self.get_or_open_connection(tenant_id, &mut guard).await?;

        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(|e| format!("{ERR_TX_BEGIN}{e}"))?;

        entry.touch();
        Ok(Box::new(SqliteTx {
            tx,
            max_result_bytes: self.opts.max_result_bytes,
            tenant_id: tenant_id.to_string(),
            rollback_sql: self.rollback_sql,
            tenant_guard: guard,
        }))
    }
}

// The tenant's connection lock is held for the whole life of the transaction:
// it's what makes tx_query/tx_execute calls exclusive against every other
// request on the same tenant. Field order matters — `tx` is dropped before
// the guard that protects it.
struct SqliteTx {
    tx: Transaction,
    max_result_bytes: usize,
    tenant_id: String,
    rollback_sql: &'static str,
    tenant_guard: OwnedMutexGuard<TenantState>,
}

impl SqliteTx {
    // Ends the transaction with `sql`. When it could not be rolled back, the
    // tenant's connection is abandoned under the lock this transaction holds,
    // before that lock is released.
    async fn end(self, sql: &str, prefix: &str) -> Result<(), String> {
        let SqliteTx { tx, tenant_id, rollback_sql, mut tenant_guard, .. } = self;
        match end_tx(tx, sql, rollback_sql).await {
            Ok(()) => Ok(()),
            Err((e, TxEnd::Clean)) => Err(format!("{prefix}{e}")),
            Err((e, TxEnd::Wedged(rollback_err))) => {
                wedged(&tenant_id, &mut tenant_guard, &rollback_err);
                Err(format!("{prefix}{e}; Rollback Error: {rollback_err}"))
            }
        }
    }
}

#[async_trait]
impl EngineTx for SqliteTx {
    async fn query(&self, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        let rows = self
            .tx
            .query(sql, to_libsql_params(params))
            .await
            .map_err(|e| format!("{ERR_SQL}{e}"))?;
        collect_result_set(rows, self.max_result_bytes, 0).await
    }

    async fn execute(&self, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let rows_affected = self
            .tx
            .execute(sql, to_libsql_params(params))
            .await
            .map_err(|e| format!("{ERR_SQL}{e}"))?;
        Ok(ExecuteResult {
            rows_affected,
            last_insert_rowid: self.tx.last_insert_rowid(),
        })
    }

    async fn commit(self: Box<Self>) -> Result<(), String> {
        (*self).end("COMMIT", ERR_TX_COMMIT).await
    }

    async fn rollback(self: Box<Self>) -> Result<(), String> {
        let sql = self.rollback_sql;
        (*self).end(sql, ERR_TX_ROLLBACK).await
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
