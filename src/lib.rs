use serde::{Deserialize, Serialize};

// Server-only imports: gated behind the `server` feature so a client-only
// consumer (e.g. books-core, depending on this crate with
// `default-features = false`) doesn't pull in libsql/dashmap/uuid/tokio's
// sync primitives at all — it only needs the trait, the wire types below,
// and the `client` module.
#[cfg(feature = "server")]
use dashmap::DashMap;
#[cfg(feature = "server")]
use libsql::{Builder, Connection, Transaction, TransactionBehavior, Value};
#[cfg(feature = "server")]
use std::path::PathBuf;
#[cfg(feature = "server")]
use std::sync::Arc;
#[cfg(feature = "server")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "server")]
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
#[cfg(feature = "server")]
use tarpc::context;
#[cfg(feature = "server")]
use tokio::sync::{Mutex, OwnedMutexGuard};
#[cfg(feature = "server")]
use uuid::Uuid;

pub mod client;

// ---------------------------------------------------------
// 1. Wire value type
// ---------------------------------------------------------
// Shared by bind parameters (in) and result-set cells (out) so both carry
// real SQLite types across the wire instead of everything getting
// stringified. Shape mirrors `libsql::Value` 1:1, same as `books-core`'s
// `DbValue` mirrors `turso::Value` 1:1 — converting to/from either is a
// trivial mapping.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum ProxyValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

#[cfg(feature = "server")]
impl From<&ProxyValue> for Value {
    fn from(v: &ProxyValue) -> Self {
        match v {
            ProxyValue::Null => Value::Null,
            ProxyValue::Integer(i) => Value::Integer(*i),
            ProxyValue::Real(f) => Value::Real(*f),
            ProxyValue::Text(s) => Value::Text(s.clone()),
            ProxyValue::Blob(b) => Value::Blob(b.clone()),
        }
    }
}

#[cfg(feature = "server")]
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

impl From<&str> for ProxyValue {
    fn from(v: &str) -> Self {
        ProxyValue::Text(v.to_owned())
    }
}

impl From<String> for ProxyValue {
    fn from(v: String) -> Self {
        ProxyValue::Text(v)
    }
}

impl From<i64> for ProxyValue {
    fn from(v: i64) -> Self {
        ProxyValue::Integer(v)
    }
}

impl From<f64> for ProxyValue {
    fn from(v: f64) -> Self {
        ProxyValue::Real(v)
    }
}

#[cfg(feature = "server")]
fn to_libsql_params(params: &[ProxyValue]) -> Vec<Value> {
    params.iter().map(Value::from).collect()
}

impl ProxyValue {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            ProxyValue::Integer(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            ProxyValue::Real(f) => Some(*f),
            _ => None,
        }
    }

    pub fn as_text(&self) -> Option<&str> {
        match self {
            ProxyValue::Text(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_blob(&self) -> Option<&[u8]> {
        match self {
            ProxyValue::Blob(b) => Some(b),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, ProxyValue::Null)
    }
}

// ---------------------------------------------------------
// 1b. Optimized Data Structures
// ---------------------------------------------------------
// SPEED UPGRADE: We dropped `HashMap` entirely.
// Returning arrays (Vec) eliminates the massive CPU overhead
// required to hash column names repeatedly for every single row.
#[derive(Serialize, Deserialize, Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<ProxyValue>>,
}

// One entry per statement submitted to execute_batch, in order.
// Only populated when the whole batch commits successfully.
#[derive(Serialize, Deserialize, Debug)]
pub struct BatchResult {
    pub results: Vec<ResultSet>,
}

// Returned by mutating statements (`execute`/`tx_execute`) instead of a
// ResultSet, mirroring sqlx's QueryResult: how many rows changed, and the
// rowid SQLite assigned to the most recent INSERT on this connection.
#[derive(Serialize, Deserialize, Debug)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

// ---------------------------------------------------------
// 2. The RPC Contract
// ---------------------------------------------------------
// New methods are appended, never inserted, after execute_batch: tarpc
// derives each method's wire discriminant from its position in this trait,
// and sample/client/client.rs keeps its own hand-duplicated copy — inserting
// a method in the middle would silently shift discriminants for every
// method declared after it.
#[tarpc::service]
pub trait DatabaseProxy {
    async fn execute_query(
        tenant_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ResultSet, String>;
    async fn execute_batch(
        tenant_id: String,
        statements: Vec<(String, Vec<ProxyValue>)>,
    ) -> Result<BatchResult, String>;
    // Autocommit single statement, like execute_query, but for
    // INSERT/UPDATE/DELETE: returns affected-row metadata instead of rows.
    async fn execute(
        tenant_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ExecuteResult, String>;
    // Interactive transaction: begin_transaction opens a transaction on the
    // tenant's connection and holds it open — across as many tx_query/
    // tx_execute round-trips as the caller wants — until commit_transaction
    // or rollback_transaction ends it (or the server's idle-transaction
    // timeout force-rolls it back). Unlike execute_batch, the caller can
    // read a row and decide the next statement based on it.
    async fn begin_transaction(tenant_id: String) -> Result<String, String>;
    async fn tx_query(
        tx_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ResultSet, String>;
    async fn tx_execute(
        tx_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ExecuteResult, String>;
    async fn commit_transaction(tx_id: String) -> Result<(), String>;
    async fn rollback_transaction(tx_id: String) -> Result<(), String>;
    // Runs a raw multi-statement SQL blob (e.g. a whole migration file) as
    // one call, letting the underlying engine's own parser split it —
    // unlike execute_batch, which takes a pre-split list of individual
    // statements. Not itself wrapped in a transaction: whether the blob's
    // statements are atomic depends on any BEGIN/COMMIT it contains itself.
    async fn execute_script(tenant_id: String, sql: String) -> Result<(), String>;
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
pub const ERR_TX_ROLLBACK: &str = "Transaction Rollback Error: ";
pub const ERR_TX_NOT_FOUND: &str = "Transaction Not Found: ";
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
// 5. Server implementation
// ---------------------------------------------------------
// Everything below (through the end of `impl ProxyServer` for
// finish_request/abort_batch) only exists when the `server` feature is on —
// see the import block at the top of this file for why.
#[cfg(feature = "server")]
mod server {
    use super::*;

    // ---------------------------------------------------------
    // 5a. Per-tenant connection state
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
        // Arc'd so begin_transaction can take an *owned* lock guard
        // (`lock_owned()`) that outlives a single RPC call and can be stashed
        // inside a TxSession across the several round-trips an interactive
        // transaction spans.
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

    fn now_millis() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    const MAX_BATCH_STATEMENTS: usize = 1000;

    // ---------------------------------------------------------
    // 5b. Interactive transaction sessions
    // ---------------------------------------------------------
    // One entry per open begin_transaction, keyed by a server-generated tx_id.
    // `_tenant_guard` is the tenant's connection lock, acquired for the whole
    // life of the session — it's what makes tx_query/tx_execute calls exclusive
    // against execute_query/execute_batch/other transactions on the same
    // tenant, and it's released (unblocking the tenant) when the session is
    // dropped, whether that's via commit, rollback, or the idle-transaction
    // timeout sweep. `tx` is behind its own Mutex (separate from the tenant
    // guard) so commit/rollback can `.take()` it out to consume it by value,
    // and so concurrent tx_query/tx_execute calls on the same tx_id don't race.
    struct TxSession {
        tx: Mutex<Option<Transaction>>,
        tenant_id: String,
        _tenant_guard: OwnedMutexGuard<TenantState>,
        last_activity: AtomicU64,
    }

    impl TxSession {
        fn touch(&self) {
            self.last_activity.store(now_millis(), Ordering::Relaxed);
        }
    }

    // ---------------------------------------------------------
    // 6. Server Implementation
    // ---------------------------------------------------------
    #[derive(Clone)]
    pub struct ProxyServer {
        data_dir: Arc<PathBuf>,
        connection_cache: Arc<DashMap<String, Arc<TenantEntry>>>,
        tx_sessions: Arc<DashMap<String, Arc<TxSession>>>,
    }

    impl ProxyServer {
        // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
        // Tests point this at a `tempfile::tempdir()` for isolation; the real
        // server points it at `./data`.
        pub fn new(data_dir: impl Into<PathBuf>) -> Self {
            ProxyServer {
                data_dir: Arc::new(data_dir.into()),
                connection_cache: Arc::new(DashMap::new()),
                tx_sessions: Arc::new(DashMap::new()),
            }
        }

        pub fn cached_tenant_count(&self) -> usize {
            self.connection_cache.len()
        }

        pub fn open_transaction_count(&self) -> usize {
            self.tx_sessions.len()
        }

        // Force-rolls-back any tx_session whose last activity is older than
        // `timeout`, freeing the tenant lock it was holding. Returns how many
        // were expired. A plain method (not a spawned task) so tests can call it
        // directly instead of waiting on a real timer; src/main.rs drives it
        // from a periodic sweep, same shape as evict_idle.
        pub async fn evict_expired_transactions(&self, timeout: Duration) -> usize {
            let cutoff = now_millis().saturating_sub(timeout.as_millis() as u64);
            let expired: Vec<String> = self
                .tx_sessions
                .iter()
                .filter(|entry| entry.value().last_activity.load(Ordering::Relaxed) <= cutoff)
                .map(|entry| entry.key().clone())
                .collect();

            for tx_id in &expired {
                self.rollback_session(tx_id, "expired (idle-transaction timeout)")
                    .await;
            }

            if !expired.is_empty() {
                metrics::counter!("proxydb_transactions_expired_total")
                    .increment(expired.len() as u64);
            }
            expired.len()
        }

        // Force-rolls-back every remaining open transaction. Called right
        // before checkpoint_all() during shutdown: by then every tarpc channel
        // has already drained (clients disconnected), so anything still open
        // here is necessarily abandoned, not a live client mid-transaction —
        // otherwise checkpoint_all() would hang waiting on a tenant lock a
        // stuck transaction is still holding.
        pub async fn rollback_all_transactions(&self) {
            let ids: Vec<String> = self.tx_sessions.iter().map(|e| e.key().clone()).collect();
            for tx_id in &ids {
                self.rollback_session(tx_id, "shutdown").await;
            }
        }

        // Shared by evict_expired_transactions and rollback_all_transactions:
        // removes the session from the map first (so no new tx_query/tx_execute
        // can start against it), takes the Transaction out, and rolls it back
        // best-effort. Dropping the returned session afterward releases
        // _tenant_guard, unblocking the tenant.
        async fn rollback_session(&self, tx_id: &str, reason: &str) {
            let Some((_, session)) = self.tx_sessions.remove(tx_id) else {
                return;
            };
            let tx = {
                let mut guard = session.tx.lock().await;
                guard.take()
            };
            if let Some(tx) = tx {
                if let Err(e) = tx.rollback().await {
                    tracing::warn!(tenant_id = %session.tenant_id, tx_id, reason, error = %e, "failed to rollback transaction");
                    return;
                }
            }
            tracing::warn!(tenant_id = %session.tenant_id, tx_id, reason, "transaction auto-rolled-back");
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
            // 6. FOREIGN KEYS: off by default in SQLite, and per-connection —
            //    setting it once at open is the only place it can be set, since
            //    every caller shares this cached connection. Without it a
            //    declared FOREIGN KEY is inert and orphaned rows are accepted
            //    silently. (T0.1; works-core and works-desktop already do this.)
            Self::apply_pragma(&new_conn, tenant_id, "PRAGMA foreign_keys = ON;").await;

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
                Err(e) => {
                    tracing::warn!(tenant_id, pragma = sql, error = %e, "failed to apply pragma")
                }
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
                    row_data.push(ProxyValue::from(row.get_value(i).unwrap_or(Value::Null)));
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
        #[tracing::instrument(skip(self, _ctx, sql, params), fields(tenant_id = %tenant_id))]
        async fn execute_query(
            self,
            _ctx: context::Context,
            tenant_id: String,
            sql: String,
            params: Vec<ProxyValue>,
        ) -> Result<ResultSet, String> {
            let start = Instant::now();

            let result = async {
                validate_tenant_id(&tenant_id)?;

                let entry = self.tenant_entry(&tenant_id);
                let mut guard = entry.state.lock().await;
                let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

                let rows = conn
                    .query(&sql, to_libsql_params(&params))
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
            statements: Vec<(String, Vec<ProxyValue>)>,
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
            for (i, (sql, params)) in statements.iter().enumerate() {
                match tx.query(sql, to_libsql_params(params)).await {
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

        #[tracing::instrument(skip(self, _ctx, sql, params), fields(tenant_id = %tenant_id))]
        async fn execute(
            self,
            _ctx: context::Context,
            tenant_id: String,
            sql: String,
            params: Vec<ProxyValue>,
        ) -> Result<ExecuteResult, String> {
            let start = Instant::now();

            let result = async {
                validate_tenant_id(&tenant_id)?;

                let entry = self.tenant_entry(&tenant_id);
                let mut guard = entry.state.lock().await;
                let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

                let rows_affected = conn
                    .execute(&sql, to_libsql_params(&params))
                    .await
                    .map_err(|e| format!("{ERR_SQL}{e}"))?;
                let last_insert_rowid = conn.last_insert_rowid();

                entry.touch();
                Ok(ExecuteResult {
                    rows_affected,
                    last_insert_rowid,
                })
            }
            .await;

            Self::finish_request("execute", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx), fields(tenant_id = %tenant_id))]
        async fn begin_transaction(
            self,
            _ctx: context::Context,
            tenant_id: String,
        ) -> Result<String, String> {
            let start = Instant::now();

            let result = async {
                validate_tenant_id(&tenant_id)?;

                let entry = self.tenant_entry(&tenant_id);
                // Owned guard (vs. entry.state.lock() elsewhere): this one has
                // to outlive the current RPC call and get stashed in the
                // TxSession, since the transaction it protects spans however
                // many tx_query/tx_execute calls the caller makes next.
                let mut guard = entry.state.clone().lock_owned().await;
                let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .await
                    .map_err(|e| format!("{ERR_TX_BEGIN}{e}"))?;

                let tx_id = Uuid::new_v4().to_string();
                let session = Arc::new(TxSession {
                    tx: Mutex::new(Some(tx)),
                    tenant_id: tenant_id.clone(),
                    _tenant_guard: guard,
                    last_activity: AtomicU64::new(now_millis()),
                });
                self.tx_sessions.insert(tx_id.clone(), session);
                entry.touch();
                Ok(tx_id)
            }
            .await;

            Self::finish_request("begin_transaction", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx, sql, params), fields(tx_id = %tx_id))]
        async fn tx_query(
            self,
            _ctx: context::Context,
            tx_id: String,
            sql: String,
            params: Vec<ProxyValue>,
        ) -> Result<ResultSet, String> {
            let start = Instant::now();

            let result = async {
                let session = self
                    .tx_sessions
                    .get(&tx_id)
                    .map(|entry| entry.value().clone())
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let guard = session.tx.lock().await;
                let tx = guard
                    .as_ref()
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let rows = tx
                    .query(&sql, to_libsql_params(&params))
                    .await
                    .map_err(|e| format!("{ERR_SQL}{e}"))?;
                let result = Self::collect_result_set(rows).await?;
                drop(guard);
                session.touch();
                Ok(result)
            }
            .await;

            Self::finish_request("tx_query", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx, sql, params), fields(tx_id = %tx_id))]
        async fn tx_execute(
            self,
            _ctx: context::Context,
            tx_id: String,
            sql: String,
            params: Vec<ProxyValue>,
        ) -> Result<ExecuteResult, String> {
            let start = Instant::now();

            let result = async {
                let session = self
                    .tx_sessions
                    .get(&tx_id)
                    .map(|entry| entry.value().clone())
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let guard = session.tx.lock().await;
                let tx = guard
                    .as_ref()
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let rows_affected = tx
                    .execute(&sql, to_libsql_params(&params))
                    .await
                    .map_err(|e| format!("{ERR_SQL}{e}"))?;
                let last_insert_rowid = tx.last_insert_rowid();
                drop(guard);
                session.touch();
                Ok(ExecuteResult {
                    rows_affected,
                    last_insert_rowid,
                })
            }
            .await;

            Self::finish_request("tx_execute", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx), fields(tx_id = %tx_id))]
        async fn commit_transaction(
            self,
            _ctx: context::Context,
            tx_id: String,
        ) -> Result<(), String> {
            let start = Instant::now();

            let result = async {
                let (_, session) = self
                    .tx_sessions
                    .remove(&tx_id)
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let tx = {
                    let mut guard = session.tx.lock().await;
                    guard.take()
                }
                .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                tx.commit().await.map_err(|e| format!("{ERR_TX_COMMIT}{e}"))
            }
            .await;

            Self::finish_request("commit_transaction", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx), fields(tx_id = %tx_id))]
        async fn rollback_transaction(
            self,
            _ctx: context::Context,
            tx_id: String,
        ) -> Result<(), String> {
            let start = Instant::now();

            let result = async {
                let (_, session) = self
                    .tx_sessions
                    .remove(&tx_id)
                    .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                let tx = {
                    let mut guard = session.tx.lock().await;
                    guard.take()
                }
                .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;

                tx.rollback()
                    .await
                    .map_err(|e| format!("{ERR_TX_ROLLBACK}{e}"))
            }
            .await;

            Self::finish_request("rollback_transaction", result, start.elapsed())
        }

        #[tracing::instrument(skip(self, _ctx, sql), fields(tenant_id = %tenant_id))]
        async fn execute_script(
            self,
            _ctx: context::Context,
            tenant_id: String,
            sql: String,
        ) -> Result<(), String> {
            let start = Instant::now();

            let result = async {
                validate_tenant_id(&tenant_id)?;

                let entry = self.tenant_entry(&tenant_id);
                let mut guard = entry.state.lock().await;
                let conn = self.get_or_open_connection(&tenant_id, &mut guard).await?;

                conn.execute_batch(&sql)
                    .await
                    .map_err(|e| format!("{ERR_SQL}{e}"))?;

                entry.touch();
                Ok(())
            }
            .await;

            Self::finish_request("execute_script", result, start.elapsed())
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
                Ok(_) => {
                    tracing::info!(elapsed_ms = elapsed.as_millis() as u64, "request completed")
                }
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

    // ---------------------------------------------------------
    // 7. Serving one client connection
    // ---------------------------------------------------------
    /// Serve every request arriving on one client connection **concurrently**.
    ///
    /// One connection carries many callers: works-server multiplexes all its
    /// HTTP requests (and works-consumer all its workers) over a single
    /// channel. Served one after another, the channel deadlocked whenever a
    /// caller held an interactive transaction on a tenant while another caller
    /// on the same connection queried that tenant: the second request blocked
    /// on the tenant lock the transaction holds, and the transaction's own next
    /// `tx_query`/`tx_execute` queued behind it on the same channel, so neither
    /// moved until the idle-transaction sweep rolled the transaction back — a
    /// ~30 s freeze that failed both requests. Concurrently, the waiting
    /// request simply waits for the lock while the transaction's own calls
    /// (which never take the tenant lock) run to commit.
    ///
    /// Awaiting the returned future drains the channel: it resolves once the
    /// client disconnects and every in-flight request has finished, which is
    /// what graceful shutdown relies on.
    pub async fn serve_connection<T>(
        channel: tarpc::server::BaseChannel<DatabaseProxyRequest, DatabaseProxyResponse, T>,
        server: ProxyServer,
    ) where
        T: tarpc::Transport<tarpc::Response<DatabaseProxyResponse>, tarpc::ClientMessage<DatabaseProxyRequest>> + Send + 'static,
    {
        use futures::StreamExt;
        use tarpc::server::Channel as _;
        channel
            .execute(server.serve())
            .for_each_concurrent(None, |request| request)
            .await;
    }
} // mod server

#[cfg(feature = "server")]
pub use server::{serve_connection, ProxyServer};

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
