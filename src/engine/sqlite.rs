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
use crate::registry::TenantRef;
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
}

impl SqliteEngine {
    // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
    pub(crate) fn new(data_dir: PathBuf) -> Self {
        SqliteEngine {
            data_dir,
            connection_cache: Arc::new(DashMap::new()),
            rollback_sql: "ROLLBACK",
        }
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
        self.connection_cache
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(TenantEntry::new()))
            .clone()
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

        // ✨ PURE SPEED OPTIMIZATIONS ✨
        // 1. WAL: Readers don't block writers, writers don't block readers.
        apply_pragma(&new_conn, tenant_id, "PRAGMA journal_mode = WAL;").await;
        // 2. NORMAL: Faster disk syncing. Safe to use with WAL.
        apply_pragma(&new_conn, tenant_id, "PRAGMA synchronous = NORMAL;").await;
        // 3. MEMORY: Keep temp tables and indices in RAM, never write to disk.
        apply_pragma(&new_conn, tenant_id, "PRAGMA temp_store = MEMORY;").await;
        // 4. CACHE: Reserve ~20MB of RAM per active tenant database.
        apply_pragma(&new_conn, tenant_id, "PRAGMA cache_size = -20000;").await;
        // 5. BUSY TIMEOUT: Allow 5000ms queueing for massive bursts instead of crashing.
        apply_pragma(&new_conn, tenant_id, "PRAGMA busy_timeout = 5000;").await;
        // 6. FOREIGN KEYS: off by default in SQLite, and per-connection —
        //    setting it once at open is the only place it can be set, since
        //    every caller shares this cached connection. Without it a
        //    declared FOREIGN KEY is inert and orphaned rows are accepted
        //    silently. (T0.1; works-core and works-desktop already do this.)
        apply_pragma(&new_conn, tenant_id, "PRAGMA foreign_keys = ON;").await;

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
async fn collect_result_set(mut rows: libsql::Rows) -> Result<ResultSet, String> {
    let mut columns = Vec::new();
    let mut result_rows = Vec::new();
    let mut is_first = true;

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
            row_data.push(ProxyValue::from(row.get_value(i).unwrap_or(Value::Null)));
        }
        result_rows.push(row_data);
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

        let result = collect_result_set(rows).await?;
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
        for (i, (sql, params)) in statements.iter().enumerate() {
            match tx.query(sql, to_libsql_params(params)).await {
                Ok(rows) => match collect_result_set(rows).await {
                    Ok(result_set) => results.push(result_set),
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
    tenant_id: String,
    rollback_sql: &'static str,
    tenant_guard: OwnedMutexGuard<TenantState>,
}

impl SqliteTx {
    // Ends the transaction with `sql`. When it could not be rolled back, the
    // tenant's connection is abandoned under the lock this transaction holds,
    // before that lock is released.
    async fn end(self, sql: &str, prefix: &str) -> Result<(), String> {
        let SqliteTx { tx, tenant_id, rollback_sql, mut tenant_guard } = self;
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
        collect_result_set(rows).await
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
