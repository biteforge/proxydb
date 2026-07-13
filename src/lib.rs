use dashmap::DashMap;
use libsql::{Builder, Connection, TransactionBehavior, Value};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tarpc::context;
use tokio::sync::Mutex;

// ---------------------------------------------------------
// 1. Optimized Data Structures
// ---------------------------------------------------------
// SPEED UPGRADE: We dropped `HashMap` entirely.
// Returning arrays (Vec) eliminates the massive CPU overhead
// required to hash column names repeatedly for every single row.
#[derive(Serialize, Deserialize, Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

// One entry per statement submitted to execute_batch, in order.
// Only populated when the whole batch commits successfully.
#[derive(Serialize, Deserialize, Debug)]
pub struct BatchResult {
    pub results: Vec<ResultSet>,
}

// ---------------------------------------------------------
// 2. The RPC Contract
// ---------------------------------------------------------
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(tenant_id: String, sql: String) -> Result<ResultSet, String>;
    async fn execute_batch(
        tenant_id: String,
        statements: Vec<String>,
    ) -> Result<BatchResult, String>;
}

// ---------------------------------------------------------
// 3. Stable error-message prefixes
// ---------------------------------------------------------
// Kept as named constants (rather than inline literals at each call site)
// so server code and tests can't drift apart on the exact wording.
pub const ERR_DB_BUILD: &str = "DB Build Error: ";
pub const ERR_DB_CONNECT: &str = "DB Connect Error: ";
pub const ERR_SQL: &str = "SQL Error: ";
pub const ERR_TX_BEGIN: &str = "Transaction Begin Error: ";
pub const ERR_TX_COMMIT: &str = "Transaction Commit Error: ";
pub const ERR_INVALID_TENANT: &str = "Invalid Tenant ID: ";
pub const ERR_VALIDATION: &str = "Validation Error: ";

// ---------------------------------------------------------
// 4. Tenant ID validation
// ---------------------------------------------------------
// tenant_id flows straight into a filesystem path (`./data/<tenant_id>.db`),
// so this is an allowlist, not a blacklist of dangerous characters.
pub const MAX_TENANT_ID_LEN: usize = 128;

pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    if tenant_id.is_empty() {
        return Err(format!("{ERR_INVALID_TENANT}tenant_id must not be empty"));
    }
    if tenant_id.len() > MAX_TENANT_ID_LEN {
        return Err(format!(
            "{ERR_INVALID_TENANT}tenant_id exceeds {MAX_TENANT_ID_LEN} characters"
        ));
    }
    if !tenant_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!(
            "{ERR_INVALID_TENANT}tenant_id must contain only ASCII letters, digits, '_' or '-'"
        ));
    }
    Ok(())
}

// ---------------------------------------------------------
// 5. Per-tenant connection state
// ---------------------------------------------------------
// One shared, cached `Connection` per tenant, guarded by a Mutex so
// `execute_batch` gets exclusive access to run BEGIN...COMMIT/ROLLBACK
// without another concurrent request interleaving on the same handle.
// `last_accessed` is used by the idle-eviction sweep.
enum TenantState {
    Empty,
    Ready(Connection),
}

struct TenantEntry {
    state: Mutex<TenantState>,
    last_accessed: AtomicU64,
}

impl TenantEntry {
    fn new() -> Self {
        TenantEntry {
            state: Mutex::new(TenantState::Empty),
            last_accessed: AtomicU64::new(now_millis()),
        }
    }

    fn touch(&self) {
        self.last_accessed.store(now_millis(), Ordering::Relaxed);
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

const MAX_BATCH_STATEMENTS: usize = 1000;

// ---------------------------------------------------------
// 6. Server Implementation
// ---------------------------------------------------------
#[derive(Clone)]
pub struct ProxyServer {
    data_dir: Arc<PathBuf>,
    connection_cache: Arc<DashMap<String, Arc<TenantEntry>>>,
}

impl ProxyServer {
    // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
    // Tests point this at a `tempfile::tempdir()` for isolation; the real
    // server points it at `./data`.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        ProxyServer {
            data_dir: Arc::new(data_dir.into()),
            connection_cache: Arc::new(DashMap::new()),
        }
    }

    pub fn cached_tenant_count(&self) -> usize {
        self.connection_cache.len()
    }

    // Drops tenant entries idle longer than `idle_timeout`, returning how
    // many were evicted. In-flight requests are unaffected: each holds its
    // own `Arc<TenantEntry>` clone independent of the map, so the underlying
    // connection isn't actually closed until every clone is dropped.
    pub fn evict_idle(&self, idle_timeout: Duration) -> usize {
        let cutoff = now_millis().saturating_sub(idle_timeout.as_millis() as u64);
        let before = self.connection_cache.len();
        self.connection_cache
            .retain(|_, entry| entry.last_accessed.load(Ordering::Relaxed) > cutoff);
        before - self.connection_cache.len()
    }

    // Best-effort WAL checkpoint on every cached tenant connection, run
    // during graceful shutdown so committed data is flushed out of the WAL
    // file into the main database file before the process exits.
    pub async fn checkpoint_all(&self) {
        for entry in self.connection_cache.iter() {
            let guard = entry.value().state.lock().await;
            if let TenantState::Ready(conn) = &*guard {
                Self::apply_pragma(conn, entry.key(), "PRAGMA wal_checkpoint(TRUNCATE);").await;
            }
        }
    }

    // Returns the tenant's cached connection, opening + PRAGMA-tuning a new
    // one on first access. Caller must already hold the tenant's state lock.
    async fn get_or_open_connection(
        &self,
        tenant_id: &str,
        state: &mut TenantState,
    ) -> Result<Connection, String> {
        if let TenantState::Ready(conn) = state {
            return Ok(conn.clone());
        }

        let db_path = self.data_dir.join(format!("{tenant_id}.db"));
        let db = Builder::new_local(&db_path)
            .build()
            .await
            .map_err(|e| format!("{ERR_DB_BUILD}{e}"))?;

        let new_conn = db.connect().map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;

        // ✨ PURE SPEED OPTIMIZATIONS ✨
        // 1. WAL: Readers don't block writers, writers don't block readers.
        Self::apply_pragma(&new_conn, tenant_id, "PRAGMA journal_mode = WAL;").await;
        // 2. NORMAL: Faster disk syncing. Safe to use with WAL.
        Self::apply_pragma(&new_conn, tenant_id, "PRAGMA synchronous = NORMAL;").await;
        // 3. MEMORY: Keep temp tables and indices in RAM, never write to disk.
        Self::apply_pragma(&new_conn, tenant_id, "PRAGMA temp_store = MEMORY;").await;
        // 4. CACHE: Reserve ~20MB of RAM per active tenant database.
        Self::apply_pragma(&new_conn, tenant_id, "PRAGMA cache_size = -20000;").await;
        // 5. BUSY TIMEOUT: Allow 5000ms queueing for massive bursts instead of crashing.
        Self::apply_pragma(&new_conn, tenant_id, "PRAGMA busy_timeout = 5000;").await;

        *state = TenantState::Ready(new_conn.clone());
        Ok(new_conn)
    }

    // Runs a PRAGMA via `query` rather than `execute`: several PRAGMAs (e.g.
    // journal_mode, busy_timeout, wal_checkpoint) return their resulting
    // value as a result row even when used in "set" form, and `execute`
    // errors with "Execute returned rows" if used on them instead.
    async fn apply_pragma(conn: &Connection, tenant_id: &str, sql: &str) {
        match conn.query(sql, ()).await {
            Ok(mut rows) => {
                if let Err(e) = rows.next().await {
                    tracing::warn!(tenant_id, pragma = sql, error = %e, "failed reading pragma result");
                }
            }
            Err(e) => tracing::warn!(tenant_id, pragma = sql, error = %e, "failed to apply pragma"),
        }
    }

    // Drains a `libsql::Rows` cursor into the wire ResultSet shape, shared by
    // both execute_query and execute_batch.
    async fn collect_result_set(mut rows: libsql::Rows) -> Result<ResultSet, String> {
        let mut columns = Vec::new();
        let mut result_rows = Vec::new();
        let mut is_first = true;

        while let Ok(Some(row)) = rows.next().await {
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
                let val_str = match row.get_value(i).unwrap_or(Value::Null) {
                    Value::Null => String::new(), // Empty string is faster than allocating "null"
                    Value::Integer(i) => i.to_string(),
                    Value::Real(f) => f.to_string(),
                    Value::Text(t) => t,
                    Value::Blob(b) => format!("<blob:{}b>", b.len()),
                };
                row_data.push(val_str);
            }
            result_rows.push(row_data);
        }

        Ok(ResultSet {
            columns,
            rows: result_rows,
        })
    }

    fn tenant_entry(&self, tenant_id: &str) -> Arc<TenantEntry> {
        self.connection_cache
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(TenantEntry::new()))
            .clone()
    }
}

impl DatabaseProxy for ProxyServer {
    #[tracing::instrument(skip(self, _ctx, sql), fields(tenant_id = %tenant_id))]
    async fn execute_query(
        self,
        _ctx: context::Context,
        tenant_id: String,
        sql: String,
    ) -> Result<ResultSet, String> {
        let start = Instant::now();

        let result = async {
            validate_tenant_id(&tenant_id)?;

            let entry = self.tenant_entry(&tenant_id);
            let mut guard = entry.state.lock().await;
            let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

            let rows = conn
                .query(&sql, ())
                .await
                .map_err(|e| format!("{ERR_SQL}{e}"))?;

            let result = Self::collect_result_set(rows).await?;
            entry.touch();
            Ok(result)
        }
        .await;

        Self::finish_request("execute_query", result, start.elapsed())
    }

    #[tracing::instrument(skip(self, _ctx, statements), fields(tenant_id = %tenant_id, statement_count = statements.len()))]
    async fn execute_batch(
        self,
        _ctx: context::Context,
        tenant_id: String,
        statements: Vec<String>,
    ) -> Result<BatchResult, String> {
        let start = Instant::now();

        let result = async {
            validate_tenant_id(&tenant_id)?;

            if statements.is_empty() {
                return Ok(BatchResult { results: vec![] });
            }
            if statements.len() > MAX_BATCH_STATEMENTS {
                return Err(format!(
                    "{ERR_VALIDATION}batch of {} statements exceeds the {MAX_BATCH_STATEMENTS}-statement limit",
                    statements.len()
                ));
            }

            let entry = self.tenant_entry(&tenant_id);
            let mut guard = entry.state.lock().await;
            let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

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
            for (i, sql) in statements.iter().enumerate() {
                match tx.query(sql, ()).await {
                    Ok(rows) => match Self::collect_result_set(rows).await {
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
                return Self::abort_batch(
                    tx,
                    &tenant_id,
                    &entry,
                    self.connection_cache.clone(),
                    i,
                    n,
                    stmt_err,
                )
                .await;
            }

            if let Err(e) = tx.commit().await {
                tracing::error!(error = %e, "batch commit failed after all statements succeeded");
                return Err(format!("{ERR_TX_COMMIT}{e}"));
            }

            entry.touch();
            Ok(BatchResult { results })
        }
        .await;

        Self::finish_request("execute_batch", result, start.elapsed())
    }
}

impl ProxyServer {
    // Records request-count/latency metrics and logs completion within the
    // caller's tracing span (added via #[tracing::instrument] on the trait
    // methods above, so tenant_id/statement_count are already attached).
    fn finish_request<T>(
        method: &'static str,
        result: Result<T, String>,
        elapsed: Duration,
    ) -> Result<T, String> {
        let outcome = if result.is_ok() { "success" } else { "error" };
        metrics::counter!("proxydb_requests_total", "method" => method, "outcome" => outcome)
            .increment(1);
        metrics::histogram!("proxydb_request_duration_seconds", "method" => method)
            .record(elapsed.as_secs_f64());

        match &result {
            Ok(_) => tracing::info!(elapsed_ms = elapsed.as_millis() as u64, "request completed"),
            Err(e) => {
                tracing::warn!(elapsed_ms = elapsed.as_millis() as u64, error = %e, "request failed")
            }
        }

        result
    }

    // Rolls back a failed batch. If rollback itself fails, the tenant's
    // connection can no longer be trusted to be in a clean autocommit state,
    // so it's evicted from the cache — the next request opens a fresh one.
    async fn abort_batch(
        tx: libsql::Transaction,
        tenant_id: &str,
        entry: &Arc<TenantEntry>,
        cache: Arc<DashMap<String, Arc<TenantEntry>>>,
        failed_index: usize,
        total: usize,
        stmt_err: String,
    ) -> Result<BatchResult, String> {
        match tx.rollback().await {
            Ok(()) => {
                entry.touch();
                Err(format!(
                    "{stmt_err} (statement {} of {total})",
                    failed_index + 1
                ))
            }
            Err(rollback_err) => {
                cache.remove(tenant_id);
                Err(format!(
                    "{stmt_err} (statement {} of {total}); Rollback Error: {rollback_err}",
                    failed_index + 1
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_tenant_ids() {
        assert!(validate_tenant_id("tenant_beta").is_ok());
        assert!(validate_tenant_id("tenant-123").is_ok());
        assert!(validate_tenant_id("A1_b2-C3").is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert!(validate_tenant_id("").is_err());
    }

    #[test]
    fn rejects_path_traversal_and_separators() {
        assert!(validate_tenant_id("../etc/passwd").is_err());
        assert!(validate_tenant_id("a/b").is_err());
        assert!(validate_tenant_id("..").is_err());
        assert!(validate_tenant_id("a\0b").is_err());
    }

    #[test]
    fn rejects_too_long() {
        let long = "a".repeat(MAX_TENANT_ID_LEN + 1);
        assert!(validate_tenant_id(&long).is_err());
    }
}
