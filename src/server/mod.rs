// ---------------------------------------------------------
// Server implementation
// ---------------------------------------------------------
// Everything that does not depend on the storage engine: tenant validation,
// interactive transaction sessions and their idle sweep, metrics, and the
// RPC surface itself. Each statement is handed to the engine the registry
// names for its tenant (docs/plan/postgres.md §3).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use tarpc::context;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::engine::sqlite::SqliteEngine;
use crate::engine::{Engine, EngineTx};
use crate::registry::{Backend, Registry};
use crate::util::now_millis;
use crate::{
    validate_tenant_id, BatchResult, DatabaseProxy, DatabaseProxyRequest, DatabaseProxyResponse, ExecuteResult,
    ProxyValue, ResultSet, ERR_TX_NOT_FOUND, ERR_VALIDATION,
};

const MAX_BATCH_STATEMENTS: usize = 1000;

// ---------------------------------------------------------
// Interactive transaction sessions
// ---------------------------------------------------------
// One entry per open begin_transaction, keyed by a server-generated tx_id.
// The engine's transaction holds whatever makes it exclusive against other
// writes to the tenant (SQLite: the tenant's connection lock), released when
// the transaction is committed, rolled back, or dropped by the
// idle-transaction sweep. `tx` sits behind its own Mutex so commit/rollback
// can `.take()` it out to consume it by value, and so concurrent
// tx_query/tx_execute calls on the same tx_id don't race.
struct TxSession {
    tx: Mutex<Option<Box<dyn EngineTx>>>,
    tenant_id: String,
    last_activity: AtomicU64,
}

impl TxSession {
    fn touch(&self) {
        self.last_activity.store(now_millis(), Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub struct ProxyServer {
    sqlite: Arc<SqliteEngine>,
    registry: Arc<Registry>,
    tx_sessions: Arc<DashMap<String, Arc<TxSession>>>,
}

impl ProxyServer {
    // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
    // Tests point this at a `tempfile::tempdir()` for isolation; the real
    // server points it at `./data`.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        ProxyServer {
            sqlite: Arc::new(SqliteEngine::new(data_dir.into())),
            registry: Arc::new(Registry::default()),
            tx_sessions: Arc::new(DashMap::new()),
        }
    }

    pub fn cached_tenant_count(&self) -> usize {
        self.sqlite.cached_tenant_count()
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
            self.rollback_session(tx_id, "expired (idle-transaction timeout)").await;
        }

        if !expired.is_empty() {
            metrics::counter!("proxydb_transactions_expired_total").increment(expired.len() as u64);
        }
        expired.len()
    }

    // Force-rolls-back every remaining open transaction. Called right before
    // checkpoint_all() during shutdown: by then every tarpc channel has
    // already drained (clients disconnected), so anything still open here is
    // necessarily abandoned, not a live client mid-transaction — otherwise
    // checkpoint_all() would hang waiting on a tenant lock a stuck
    // transaction is still holding.
    pub async fn rollback_all_transactions(&self) {
        let ids: Vec<String> = self.tx_sessions.iter().map(|e| e.key().clone()).collect();
        for tx_id in &ids {
            self.rollback_session(tx_id, "shutdown").await;
        }
    }

    // Shared by evict_expired_transactions and rollback_all_transactions:
    // removes the session from the map first (so no new tx_query/tx_execute
    // can start against it), takes the transaction out, and rolls it back
    // best-effort, which releases the tenant.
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

    // Drops idle SQLite tenant connections; see SqliteEngine::evict_idle.
    pub fn evict_idle(&self, idle_timeout: Duration) -> usize {
        self.sqlite.evict_idle(idle_timeout)
    }

    // Best-effort WAL checkpoint for every cached SQLite tenant, run during
    // graceful shutdown.
    pub async fn checkpoint_all(&self) {
        self.sqlite.checkpoint_all().await;
    }

    // Validates the tenant id and returns the engine that holds it.
    async fn engine_for(&self, tenant_id: &str) -> Result<&dyn Engine, String> {
        validate_tenant_id(tenant_id)?;
        match self.registry.resolve(tenant_id).await? {
            Backend::Sqlite => Ok(self.sqlite.as_ref()),
            Backend::Postgres => Err(format!("{ERR_VALIDATION}the postgres engine is not enabled")),
        }
    }

    fn session(&self, tx_id: &str) -> Result<Arc<TxSession>, String> {
        self.tx_sessions
            .get(tx_id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))
    }

    // Removes a session and takes its transaction out, for commit/rollback.
    async fn take_session(&self, tx_id: &str) -> Result<Box<dyn EngineTx>, String> {
        let (_, session) = self
            .tx_sessions
            .remove(tx_id)
            .ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;
        let mut guard = session.tx.lock().await;
        guard.take().ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))
    }

    // Records request-count/latency metrics and logs completion within the
    // caller's tracing span (added via #[tracing::instrument] on the trait
    // methods below, so tenant_id/statement_count are already attached).
    fn finish_request<T>(method: &'static str, result: Result<T, String>, elapsed: Duration) -> Result<T, String> {
        let outcome = if result.is_ok() { "success" } else { "error" };
        metrics::counter!("proxydb_requests_total", "method" => method, "outcome" => outcome).increment(1);
        metrics::histogram!("proxydb_request_duration_seconds", "method" => method).record(elapsed.as_secs_f64());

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
        let result = async { self.engine_for(&tenant_id).await?.query(&tenant_id, &sql, &params).await }.await;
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
            let engine = self.engine_for(&tenant_id).await?;
            if statements.is_empty() {
                return Ok(BatchResult { results: vec![] });
            }
            if statements.len() > MAX_BATCH_STATEMENTS {
                return Err(format!(
                    "{ERR_VALIDATION}batch of {} statements exceeds the {MAX_BATCH_STATEMENTS}-statement limit",
                    statements.len()
                ));
            }
            engine.batch(&tenant_id, &statements).await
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
        let result = async { self.engine_for(&tenant_id).await?.execute(&tenant_id, &sql, &params).await }.await;
        Self::finish_request("execute", result, start.elapsed())
    }

    #[tracing::instrument(skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn begin_transaction(self, _ctx: context::Context, tenant_id: String) -> Result<String, String> {
        let start = Instant::now();
        let result = async {
            let tx = self.engine_for(&tenant_id).await?.begin(&tenant_id).await?;
            let tx_id = Uuid::new_v4().to_string();
            let session = Arc::new(TxSession {
                tx: Mutex::new(Some(tx)),
                tenant_id: tenant_id.clone(),
                last_activity: AtomicU64::new(now_millis()),
            });
            self.tx_sessions.insert(tx_id.clone(), session);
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
            let session = self.session(&tx_id)?;
            let guard = session.tx.lock().await;
            let tx = guard.as_ref().ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;
            let result = tx.query(&sql, &params).await?;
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
            let session = self.session(&tx_id)?;
            let guard = session.tx.lock().await;
            let tx = guard.as_ref().ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;
            let result = tx.execute(&sql, &params).await?;
            drop(guard);
            session.touch();
            Ok(result)
        }
        .await;
        Self::finish_request("tx_execute", result, start.elapsed())
    }

    #[tracing::instrument(skip(self, _ctx), fields(tx_id = %tx_id))]
    async fn commit_transaction(self, _ctx: context::Context, tx_id: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async { self.take_session(&tx_id).await?.commit().await }.await;
        Self::finish_request("commit_transaction", result, start.elapsed())
    }

    #[tracing::instrument(skip(self, _ctx), fields(tx_id = %tx_id))]
    async fn rollback_transaction(self, _ctx: context::Context, tx_id: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async { self.take_session(&tx_id).await?.rollback().await }.await;
        Self::finish_request("rollback_transaction", result, start.elapsed())
    }

    #[tracing::instrument(skip(self, _ctx, sql), fields(tenant_id = %tenant_id))]
    async fn execute_script(self, _ctx: context::Context, tenant_id: String, sql: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async { self.engine_for(&tenant_id).await?.script(&tenant_id, &sql).await }.await;
        Self::finish_request("execute_script", result, start.elapsed())
    }
}

// ---------------------------------------------------------
// Serving one client connection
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
    T: tarpc::Transport<tarpc::Response<DatabaseProxyResponse>, tarpc::ClientMessage<DatabaseProxyRequest>>
        + Send
        + 'static,
{
    use futures::StreamExt;
    use tarpc::server::Channel as _;
    channel
        .execute(server.serve())
        .for_each_concurrent(None, |request| request)
        .await;
}
