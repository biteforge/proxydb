pub mod limits;
pub mod listen;
pub mod tuning;
#[cfg(feature = "postgres")]
mod external;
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

#[cfg(feature = "postgres")]
use crate::engine::postgres::{primary_pool, ClusterSpec, PgSettings, PostgresEngine};
use crate::engine::sqlite::SqliteEngine;
use crate::engine::{Engine, EngineTx};
use crate::registry::{Backend, Registry, TenantRef};
#[cfg(feature = "postgres")]
use crate::registry::{Placement, UnknownTenant, BOOTSTRAP_SQL, CLUSTER_SQL, DEFAULT_CLUSTER, PGVECTOR_REQUIRED_ENV, PGVECTOR_SQL, PGVECTOR_VERSION_SQL, SQLITE_COMPAT_SQL};
use crate::util::now_millis;
use crate::engine::translate::reads_only;
use crate::{
    ERR_DB_BUILD,
    validate_tenant_id, BatchResult, DatabaseProxy, DatabaseProxyRequest, DatabaseProxyResponse, ExecuteResult,
    CommitStatus, EngineJob, ExternalReport, ExternalRequest, MaintenanceRequest, Preflight, ProxyValue, ResultSet, TargetSchema, TenantInfo, TenantStatus,
    ERR_DB_CONNECT, ERR_FORBIDDEN, ERR_SQL,
    ERR_TENANT_MAINTENANCE, ERR_TX_NOT_FOUND, ERR_VALIDATION,
};

/// What a request does to a tenant, for the maintenance check (§8b).
enum Access<'a> {
    Read(&'a str),
    Write,
}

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
    #[cfg(feature = "postgres")]
    postgres: Option<Arc<PostgresEngine>>,
    // The other Postgres clusters, by name (lean-runtime L6). `postgres` is
    // the default cluster, where the registry lives.
    #[cfg(feature = "postgres")]
    pg_clusters: Arc<std::collections::BTreeMap<String, Arc<PostgresEngine>>>,
    // Customers' own servers (L7), built on first use from the registry.
    #[cfg(feature = "postgres")]
    externals: Arc<DashMap<String, Arc<PostgresEngine>>>,
    #[cfg(feature = "postgres")]
    external: Arc<external::ExternalConfig>,
    registry: Arc<Registry>,
    tx_sessions: Arc<DashMap<String, Arc<TxSession>>>,
    // Who is on the other end of this connection: the URI SAN of its client
    // certificate (docs/plan/postgres.md §8a). Set per connection.
    caller: Option<Arc<str>>,
    access: Arc<AccessPolicy>,
    // Requests served at once that may wait on a tenant (lean-runtime L1);
    // None = no cap. Shared by every connection.
    inflight: Option<Arc<tokio::sync::Semaphore>>,
    // Commit keys (lean-runtime C): how long they are kept, and when each
    // tenant's old keys were last pruned.
    commit_key_ttl: Duration,
    commit_prunes: Arc<DashMap<String, Instant>>,
}

/// Who a client certificate (DER) says the caller is: its first URI SAN,
/// e.g. `spiffe://worksh.io/works-admin` (docs/plan/postgres.md §8a). `None`
/// for a certificate without one, which then is no admin.
pub fn caller_identity(cert_der: &[u8]) -> Option<String> {
    let (_, parsed) = x509_parser::parse_x509_certificate(cert_der).ok()?;
    let san = parsed.subject_alternative_name().ok()??;
    san.value.general_names.iter().find_map(|n| match n {
        x509_parser::extensions::GeneralName::URI(u) => Some(u.to_string()),
        _ => None,
    })
}

/// Which callers may use the admin methods, and the one tenant they may also
/// read and write: the control plane.
#[derive(Debug, Clone)]
pub struct AccessPolicy {
    /// PROXYDB_ADMIN_CLIENTS. Empty: the admin methods are off.
    pub admin_clients: Vec<String>,
    /// PROXYDB_CONTROL_PLANE_TENANT: the only tenant an admin caller reaches
    /// with the data methods, and one that cannot be put in maintenance.
    pub control_plane_tenant: String,
    /// PROXYDB_LIMITED_CLIENTS / PROXYDB_LIMITS_MODE: callers that may
    /// write only some tables (see `limits`).
    pub write_limits: limits::WriteLimits,
}

impl Default for AccessPolicy {
    fn default() -> Self {
        AccessPolicy { admin_clients: vec![], control_plane_tenant: "works-main-db".into(), write_limits: Default::default() }
    }
}

impl ProxyServer {
    // `data_dir` holds one SQLite file per tenant (`<data_dir>/<tenant_id>.db`).
    // Tests point this at a `tempfile::tempdir()` for isolation; the real
    // server points it at `./data`.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        ProxyServer {
            sqlite: Arc::new(SqliteEngine::new(data_dir.clone())),
            #[cfg(feature = "postgres")]
            postgres: None,
            #[cfg(feature = "postgres")]
            pg_clusters: Default::default(),
            #[cfg(feature = "postgres")]
            externals: Default::default(),
            #[cfg(feature = "postgres")]
            external: Default::default(),
            registry: Arc::new(Registry::sqlite_only(data_dir)),
            tx_sessions: Arc::new(DashMap::new()),
            inflight: None,
            commit_key_ttl: Duration::from_secs(24 * 3600),
            commit_prunes: Arc::new(DashMap::new()),
            caller: None,
            access: Arc::new(AccessPolicy::default()),
        }
    }

    pub(crate) fn registry_ref(&self) -> &Registry {
        &self.registry
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn postgres_ref(&self) -> Option<&PostgresEngine> {
        self.postgres.as_deref()
    }

    // Every Postgres cluster's engine built so far, the default first.
    #[cfg(feature = "postgres")]
    fn all_pg(&self) -> Vec<Arc<PostgresEngine>> {
        let mut all: Vec<_> = self.postgres.iter().chain(self.pg_clusters.values()).cloned().collect();
        all.extend(self.externals.iter().map(|e| e.value().clone()));
        all
    }

    /// Adds more Postgres clusters beside the default one, and the rule for
    /// where new tenants go (lean-runtime L6, D11). Each cluster gets its
    /// own pools, replicas, poller and fences from `base` with its own URLs,
    /// and its database gets the function schema. Call it while building
    /// the server, before [`Self::with_tuning`].
    #[cfg(feature = "postgres")]
    pub async fn with_pg_clusters(mut self, base: &PgSettings, clusters: Vec<ClusterSpec>, place: Placement) -> Result<Self, String> {
        let mut engines = std::collections::BTreeMap::new();
        let mut pools = Vec::new();
        for c in clusters {
            if c.name == DEFAULT_CLUSTER || c.name.is_empty() || engines.contains_key(&c.name) {
                return Err(format!("{ERR_VALIDATION}cluster name {:?} is reserved, empty or used twice", c.name));
            }
            let settings = PgSettings { primary_url: c.primary_url, replica_urls: c.replica_urls, ..base.clone() };
            let pool = primary_pool(&settings)?;
            let client = pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}cluster {}: {e}", c.name))?;
            for sql in [CLUSTER_SQL, SQLITE_COMPAT_SQL, PGVECTOR_SQL] {
                client.batch_execute(sql).await.map_err(|e| format!("{ERR_DB_CONNECT}preparing cluster {}: {e}", c.name))?;
            }
            drop(client);
            engines.insert(c.name.clone(), Arc::new(PostgresEngine::new(pool.clone(), &settings)?));
            pools.push((c.name, pool));
        }
        Arc::get_mut(&mut self.registry)
            .expect("with_pg_clusters is called before the server is shared")
            .set_clusters(pools, place)?;
        self.pg_clusters = Arc::new(engines);
        Ok(self)
    }

    pub(crate) fn sqlite_ref(&self) -> &SqliteEngine {
        &self.sqlite
    }

    pub(crate) fn open_transactions_for(&self, tenant_id: &str) -> usize {
        self.tx_sessions.iter().filter(|e| e.value().tenant_id == tenant_id).count()
    }

    pub(crate) async fn rollback_transactions_for(&self, tenant_id: &str) {
        let ids: Vec<String> =
            self.tx_sessions.iter().filter(|e| e.value().tenant_id == tenant_id).map(|e| e.key().clone()).collect();
        for tx_id in &ids {
            self.rollback_session(tx_id, "tenant frozen for a move").await;
        }
    }

    // A move still `running` at boot was cut short by a restart: it never
    // resumes. Its job fails as `interrupted`, its half-made Postgres schema
    // goes, and the tenant is active on SQLite again (§8a).
    #[cfg(feature = "postgres")]
    async fn fail_interrupted_moves(&self) -> Result<(), String> {
        let Some(pg) = self.postgres.as_ref() else { return Ok(()) };
        let client = pg.pool().get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let rows = client
            .query(
                "UPDATE proxydb.engine_migrations SET state = 'interrupted', finished_at = now(),
                        error = 'proxydb restarted during the move'
                 WHERE state = 'running' RETURNING tenant_id, target",
                &[],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        for r in rows {
            let (tenant, target): (String, String) = (r.get(0), r.get(1));
            if let Some(cluster) = crate::migrate_cluster::cluster_target(&target) {
                // Between clusters: the registry flips only after the copy
                // commits, so the tenant is still where it was.
                tracing::warn!(tenant_id = %tenant, cluster, "a move between clusters was interrupted by a restart; the tenant stays where it was");
                let t = self.registry.resolve(&tenant).await?;
                if t.cluster != cluster {
                    let _ = self.registry.drop_pg_home(&tenant, cluster).await;
                }
                self.registry.set_backend_state(&tenant, Backend::Postgres, "active").await?;
                continue;
            }
            tracing::warn!(tenant_id = %tenant, "a move was interrupted by a restart; the tenant stays on SQLite");
            let t = self.registry.resolve(&tenant).await?;
            let _ = self.registry.drop_pg_home(&tenant, &t.cluster).await;
            self.registry.set_backend_state(&tenant, Backend::Sqlite, "active").await?;
        }
        Ok(())
    }

    // An engine move's target: `postgres` (from SQLite) or
    // `postgres:<cluster>` (between clusters, L6).
    #[cfg(feature = "postgres")]
    async fn move_fingerprint(&self, tenant_id: &str, target: &str) -> Result<String, String> {
        if target != "postgres" && crate::migrate_cluster::cluster_target(target).is_none() {
            return Err(format!("{ERR_VALIDATION}a move's target is postgres or postgres:<cluster>, not {target}"));
        }
        match self.registry.resolve(tenant_id).await?.backend {
            Backend::Sqlite => self.sqlite_fingerprint(tenant_id).await,
            Backend::Postgres => self.pg_fingerprint(tenant_id).await,
        }
    }

    #[cfg(feature = "postgres")]
    async fn run_move(&self, tenant_id: &str, target: &str, schema: &TargetSchema, commit: bool) -> Result<crate::MoveReport, String> {
        let cluster = match crate::migrate_cluster::cluster_target(target) {
            _ if target == "postgres" => return self.move_to_postgres(tenant_id, schema, commit).await,
            Some(cluster) => cluster,
            None => return Err(format!("{ERR_VALIDATION}a move's target is postgres or postgres:<cluster>, not {target}")),
        };
        // A customer's server holds its own tenant and no other (D7).
        if crate::registry::is_external(cluster) && cluster != crate::registry::external_cluster(tenant_id) {
            return Err(format!("{ERR_VALIDATION}{cluster} holds another tenant's database, not {tenant_id}'s"));
        }
        match self.registry.resolve(tenant_id).await?.backend {
            Backend::Sqlite => self.move_to_postgres_on(tenant_id, schema, Some(cluster), commit).await,
            Backend::Postgres => self.move_to_cluster(tenant_id, cluster, schema, commit).await,
        }
    }

    #[cfg(feature = "postgres")]
    async fn record_job(&self, job: &EngineJob) -> Result<(), String> {
        let pg = self.postgres.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}no postgres"))?;
        let client = pg.pool().get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let report = job.report.as_ref().map(|r| serde_json::to_value(r).unwrap_or_default());
        client
            .execute(
                "INSERT INTO proxydb.engine_migrations (job_id, tenant_id, target, state, report, error, finished_at)
                 VALUES ($1, $2, $3, $4, $5, $6, CASE WHEN $4 = 'running' THEN NULL ELSE now() END)
                 ON CONFLICT (job_id) DO UPDATE SET state = excluded.state, report = excluded.report,
                    error = excluded.error, finished_at = excluded.finished_at",
                &[&job.job_id, &job.tenant_id, &job.target, &job.state, &report, &job.error],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}recording the job: {e}"))?;
        Ok(())
    }

    /// The same server, for a connection whose client is `caller`.
    pub fn for_caller(&self, caller: Option<String>) -> Self {
        let mut s = self.clone();
        s.caller = caller.map(Arc::from);
        s
    }

    pub fn with_access_policy(mut self, policy: AccessPolicy) -> Self {
        self.access = Arc::new(policy);
        self
    }

    /// Applies the limits from `PROXYDB_PROFILE` and its variables
    /// (lean-runtime L1). Call it while building the server, before it is
    /// cloned into any connection: it panics otherwise.
    pub fn with_tuning(mut self, t: &tuning::Tuning) -> Self {
        Arc::get_mut(&mut self.sqlite)
            .expect("with_tuning is called before the server is shared")
            .set_options(t.sqlite.clone());
        #[cfg(feature = "postgres")]
        for pg in self.all_pg() {
            pg.set_max_result_bytes(t.sqlite.max_result_bytes);
            pg.set_replica_poll(t.pg_replica_poll);
        }
        self.inflight = (t.max_inflight > 0).then(|| Arc::new(tokio::sync::Semaphore::new(t.max_inflight)));
        self.commit_key_ttl = t.commit_key_ttl;
        self
    }

    // Waits for a slot under PROXYDB_MAX_INFLIGHT. Only requests that may
    // wait on a tenant take one. tx_query, tx_execute, commit_transaction
    // and rollback_transaction never do: they never wait on a tenant lock,
    // and making them wait for a slot would rebuild the deadlock
    // serve_connection describes (every slot held by requests waiting on a
    // lock that only a starved transaction can release).
    async fn admit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let sem = self.inflight.as_ref()?;
        if let Ok(p) = sem.clone().try_acquire_owned() {
            return Some(p);
        }
        let _queued = Queued::start();
        sem.clone().acquire_owned().await.ok()
    }

    /// How long a Postgres request waits for a pooled connection before it
    /// is refused (`PROXYDB_PG_CHECKOUT_TIMEOUT_MS`; default 5 s). No effect
    /// without the Postgres engine.
    pub fn with_pg_checkout_timeout(self, timeout: Duration) -> Self {
        let _ = timeout;
        #[cfg(feature = "postgres")]
        for pg in self.all_pg() {
            pg.set_checkout_timeout(timeout);
        }
        self
    }

    fn is_admin(&self) -> bool {
        self.caller.as_deref().is_some_and(|c| self.access.admin_clients.iter().any(|a| a == c))
    }

    fn require_admin(&self) -> Result<(), String> {
        if self.is_admin() {
            Ok(())
        } else {
            Err(format!("{ERR_FORBIDDEN}admin methods need an admin client certificate"))
        }
    }

    // Both engines: SQLite files in `data_dir` for the tenants still there,
    // Postgres for the rest, with the registry on the Postgres primary.
    // Creates the registry and function schemas if they are missing, and
    // fails if the primary cannot be reached.
    #[cfg(feature = "postgres")]
    pub async fn with_postgres(
        data_dir: impl Into<PathBuf>,
        settings: PgSettings,
        unknown: UnknownTenant,
    ) -> Result<Self, String> {
        let required = std::env::var(PGVECTOR_REQUIRED_ENV).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        Self::with_postgres_requiring(data_dir, settings, unknown, required).await
    }

    /// [`Self::with_postgres`], saying explicitly whether boot requires
    /// pgvector (works-core native-agents.md §8.2) instead of reading
    /// `PROXYDB_REQUIRE_PGVECTOR`.
    #[cfg(feature = "postgres")]
    pub async fn with_postgres_requiring(
        data_dir: impl Into<PathBuf>,
        settings: PgSettings,
        unknown: UnknownTenant,
        require_pgvector: bool,
    ) -> Result<Self, String> {
        let data_dir = data_dir.into();
        let pool = primary_pool(&settings)?;
        let client = pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}postgres primary: {e}"))?;
        client
            .batch_execute(BOOTSTRAP_SQL)
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}bootstrapping the registry: {e}"))?;
        client
            .batch_execute(CLUSTER_SQL)
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}creating the function schema: {e}"))?;
        client
            .batch_execute(SQLITE_COMPAT_SQL)
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}creating the SQLite functions: {e}"))?;
        client.batch_execute(PGVECTOR_SQL).await.map_err(|e| format!("{ERR_DB_CONNECT}checking pgvector: {e}"))?;
        let pgvector: Option<String> = client
            .query_opt(PGVECTOR_VERSION_SQL, &[])
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}checking pgvector: {e}"))?
            .map(|r| r.get(0));
        match (&pgvector, require_pgvector) {
            (Some(v), _) => tracing::info!(version = %v, "pgvector installed"),
            (None, true) => {
                return Err(format!(
                    "{ERR_DB_CONNECT}the Postgres primary has no pgvector, and {PGVECTOR_REQUIRED_ENV} is set: \
                     use an image that carries it (pgvector/pgvector:pg17) or have an operator CREATE EXTENSION vector WITH SCHEMA proxydb_fn"
                ))
            }
            (None, false) => tracing::warn!("no pgvector on the Postgres primary; tenants that need the vector type will fail their migration"),
        }
        drop(client);
        let server = ProxyServer {
            sqlite: Arc::new(SqliteEngine::new(data_dir.clone())),
            postgres: Some(Arc::new(PostgresEngine::new(pool.clone(), &settings)?)),
            pg_clusters: Default::default(),
            externals: Default::default(),
            external: Arc::new(external::ExternalConfig::from_env(&settings)?),
            registry: Arc::new(Registry::with_postgres(pool, data_dir, unknown)),
            tx_sessions: Arc::new(DashMap::new()),
            inflight: None,
            commit_key_ttl: Duration::from_secs(24 * 3600),
            commit_prunes: Arc::new(DashMap::new()),
            caller: None,
            access: Arc::new(AccessPolicy::default()),
        };
        server.fail_interrupted_moves().await?;
        let recorded = server.registry.backfill_sqlite_files().await?;
        if recorded > 0 {
            tracing::info!(recorded, "recorded existing SQLite tenants in the registry");
        }
        Ok(server)
    }

    #[cfg(feature = "postgres")]
    async fn engine_job_row(&self, job_id: String) -> Result<EngineJob, String> {
        let pg = self.postgres.as_ref().ok_or_else(|| format!("{ERR_VALIDATION}no postgres"))?;
        let client = pg.pool().get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let row = client
            .query_opt(
                "SELECT tenant_id, target, state, report, error, (extract(epoch FROM started_at) * 1000)::int8,
                        (extract(epoch FROM finished_at) * 1000)::int8
                 FROM proxydb.engine_migrations WHERE job_id = $1",
                &[&job_id],
            )
            .await
            .map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?
            .ok_or_else(|| format!("{ERR_VALIDATION}no move {job_id}"))?;
        Ok(EngineJob {
            job_id,
            tenant_id: row.get(0),
            target: row.get(1),
            state: row.get(2),
            report: row.get::<_, Option<serde_json::Value>>(3).and_then(|v| serde_json::from_value(v).ok()),
            error: row.get(4),
            started_at_ms: row.get(5),
            finished_at_ms: row.get(6),
        })
    }
    fn has_postgres(&self) -> bool {
        #[cfg(feature = "postgres")]
        return self.postgres.is_some();
        #[cfg(not(feature = "postgres"))]
        false
    }
}

// The lite build: the engine-move methods stay in the trait (its order is
// the wire format) and refuse, as they do when Postgres is not enabled.
#[cfg(not(feature = "postgres"))]
impl ProxyServer {
    async fn engine_job_row(&self, _job_id: String) -> Result<EngineJob, String> {
        Err(no_postgres())
    }
    async fn record_job(&self, _job: &EngineJob) -> Result<(), String> {
        Err(no_postgres())
    }
    async fn move_fingerprint(&self, _tenant_id: &str, _target: &str) -> Result<String, String> {
        Err(no_postgres())
    }
    async fn run_move(&self, _tenant_id: &str, _target: &str, _schema: &TargetSchema, _commit: bool) -> Result<crate::MoveReport, String> {
        Err(no_postgres())
    }
    async fn register_external(&self, _tenant_id: &str, _request: &ExternalRequest) -> Result<ExternalReport, String> {
        Err(no_postgres())
    }
    async fn external_report(&self, _tenant_id: &str) -> Result<ExternalReport, String> {
        Err(no_postgres())
    }
    async fn remove_external(&self, _tenant_id: &str) -> Result<(), String> {
        Err(no_postgres())
    }
}

#[cfg(not(feature = "postgres"))]
fn no_postgres() -> String {
    format!("{ERR_VALIDATION}this proxydb is built without postgres (the lite image)")
}

impl ProxyServer {
    /// Closes idle pooled Postgres connections and prunes per-tenant
    /// bookkeeping (lean-runtime L1). Returns how many connections closed.
    pub fn reap_idle_pg(&self, idle: Duration) -> usize {
        #[cfg(feature = "postgres")]
        return self.all_pg().iter().map(|pg| pg.reap_idle(idle)).sum();
        #[cfg(not(feature = "postgres"))]
        {
            let _ = idle;
            0
        }
    }

    /// SQLite's own allocations across every tenant connection: (now, peak).
    pub fn sqlite_memory_bytes(&self) -> (i64, i64) {
        // SAFETY: plain reads of SQLite's global allocation counters.
        unsafe { (rusqlite::ffi::sqlite3_memory_used(), rusqlite::ffi::sqlite3_memory_highwater(0)) }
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

    // Copies every SQLite tenant changed since its last copy into `dir`
    // (N0.2); see SqliteEngine::snapshot_changed.
    pub async fn snapshot_sqlite(&self, dir: &std::path::Path) -> (usize, usize, Vec<(String, String)>) {
        self.sqlite.snapshot_changed(dir).await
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

    // A limited caller's statement: refused unless it writes only the
    // caller's tables (N7.1). Callers that are not limited pass untouched.
    fn check_limits(&self, sql: &str) -> Result<(), String> {
        let Some(allowed) = self.access.write_limits.for_caller(self.caller.as_deref()) else {
            return Ok(());
        };
        let Some(why) = limits::refusal(allowed, sql) else {
            return Ok(());
        };
        if self.access.write_limits.report_only {
            tracing::warn!(caller = self.caller.as_deref().unwrap_or(""), reason = %why, "limited client: would refuse (report mode)");
            return Ok(());
        }
        tracing::warn!(caller = self.caller.as_deref().unwrap_or(""), reason = %why, "limited client refused");
        Err(format!("{ERR_FORBIDDEN}{why}"))
    }

    // Scripts and provisioning: never for a limited caller.
    fn refuse_if_limited(&self, what: &str) -> Result<(), String> {
        if self.access.write_limits.for_caller(self.caller.as_deref()).is_none() {
            return Ok(());
        }
        if self.access.write_limits.report_only {
            tracing::warn!(caller = self.caller.as_deref().unwrap_or(""), what, "limited client: would refuse (report mode)");
            return Ok(());
        }
        Err(format!("{ERR_FORBIDDEN}{what} is not allowed for this client"))
    }

    // Validates the tenant id and returns it resolved, with its engine,
    // after the caller and maintenance checks for what the request does.
    async fn engine_for_access(&self, tenant_id: &str, access: Access<'_>) -> Result<(TenantRef, Arc<dyn Engine>), String> {
        let (t, engine) = self.engine_for(tenant_id).await?;
        if self.is_admin() && tenant_id != self.access.control_plane_tenant {
            return Err(format!("{ERR_FORBIDDEN}an admin caller reaches only {}", self.access.control_plane_tenant));
        }
        Self::check_maintenance(&t, access)?;
        Ok((t, engine))
    }

    // A tenant being moved is read-only; an active window refuses writes, or
    // everything when offline. The JSON says when it is expected to end.
    fn check_maintenance(t: &TenantRef, access: Access<'_>) -> Result<(), String> {
        let now = crate::util::now_millis() as i64;
        let window = t.maintenance.as_ref().filter(|m| m.starts_at_ms <= now);
        let mode = match (t.state.as_str(), window) {
            (_, Some(m)) if m.mode == "offline" => "offline",
            ("migrating", _) => "read_only",
            (_, Some(_)) => "read_only",
            _ => return Ok(()),
        };
        let refused = match access {
            Access::Write => true,
            Access::Read(sql) => mode == "offline" || !reads_only(sql),
        };
        if !refused {
            return Ok(());
        }
        let body = serde_json::json!({ "mode": mode, "ends_at_ms": window.and_then(|m| m.ends_at_ms) });
        metrics::counter!("proxydb_maintenance_refused_total", "mode" => mode).increment(1);
        Err(format!("{ERR_TENANT_MAINTENANCE}{body}"))
    }

    // Validates the tenant id and returns it resolved, with its engine.
    async fn engine_for(&self, tenant_id: &str) -> Result<(TenantRef, Arc<dyn Engine>), String> {
        validate_tenant_id(tenant_id)?;
        let t = self.registry.resolve(tenant_id).await?;
        let engine: Arc<dyn Engine> = match t.backend {
            Backend::Sqlite => self.sqlite.clone(),
            #[cfg(feature = "postgres")]
            Backend::Postgres if self.postgres.is_none() => {
                return Err(format!("{ERR_VALIDATION}{tenant_id} is on postgres, which is not enabled"))
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres => self.cluster_engine(&t.cluster).await?,
            #[cfg(not(feature = "postgres"))]
            Backend::Postgres => return Err(format!("{ERR_VALIDATION}{tenant_id} is on postgres, which is not enabled")),
        };
        Ok((t, engine))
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
        // A refusal for a maintenance window is the window working, not a
        // failure: works-consumer alone asks every tenant once a second whether
        // a lot is due, so a closed tenant would otherwise log a warning a
        // second. Counted under its own outcome, logged at debug.
        let refused = matches!(&result, Err(e) if e.starts_with(ERR_TENANT_MAINTENANCE));
        let outcome = match &result {
            Ok(_) => "success",
            Err(_) if refused => "maintenance",
            Err(_) => "error",
        };
        metrics::counter!("proxydb_requests_total", "method" => method, "outcome" => outcome).increment(1);
        metrics::histogram!("proxydb_request_duration_seconds", "method" => method).record(elapsed.as_secs_f64());

        match &result {
            Ok(_) => {
                // Debug, not info: at info this was a formatted log line per
                // request, a real cost on half a core (lean-runtime L2).
                tracing::debug!(elapsed_ms = elapsed.as_millis() as u64, "request completed")
            }
            Err(e) if refused => {
                tracing::debug!(error = %e, "refused for maintenance")
            }
            Err(e) => {
                tracing::warn!(elapsed_ms = elapsed.as_millis() as u64, error = %e, "request failed")
            }
        }

        result
    }
}

impl DatabaseProxy for ProxyServer {
    #[tracing::instrument(level = "debug", skip(self, _ctx, sql, params), fields(tenant_id = %tenant_id))]
    async fn execute_query(
        self,
        _ctx: context::Context,
        tenant_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ResultSet, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            // How the panic-isolation test makes one request panic.
            #[cfg(test)]
            if sql == PANIC_FOR_TEST {
                panic!("a request panicked on purpose");
            }
            self.check_limits(&sql)?;
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Read(&sql)).await?;
            engine.query(&t, &sql, &params).await
        }
        .await;
        if let Ok(rs) = &result {
            record_result_bytes(rs.approx_bytes());
        }
        Self::finish_request("execute_query", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, statements), fields(tenant_id = %tenant_id, statement_count = statements.len()))]
    async fn execute_batch(
        self,
        _ctx: context::Context,
        tenant_id: String,
        statements: Vec<(String, Vec<ProxyValue>)>,
    ) -> Result<BatchResult, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            for (sql, _) in &statements {
                self.check_limits(sql)?;
            }
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Write).await?;
            if statements.is_empty() {
                return Ok(BatchResult { results: vec![] });
            }
            if statements.len() > MAX_BATCH_STATEMENTS {
                return Err(format!(
                    "{ERR_VALIDATION}batch of {} statements exceeds the {MAX_BATCH_STATEMENTS}-statement limit",
                    statements.len()
                ));
            }
            engine.batch(&t, &statements).await
        }
        .await;
        if let Ok(b) = &result {
            record_result_bytes(b.results.iter().map(ResultSet::approx_bytes).sum());
        }
        Self::finish_request("execute_batch", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, sql, params), fields(tenant_id = %tenant_id))]
    async fn execute(
        self,
        _ctx: context::Context,
        tenant_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ExecuteResult, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            self.check_limits(&sql)?;
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Write).await?;
            engine.execute(&t, &sql, &params).await
        }
        .await;
        Self::finish_request("execute", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn begin_transaction(self, _ctx: context::Context, tenant_id: String) -> Result<String, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Write).await?;
            let tx = engine.begin(&t).await?;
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

    #[tracing::instrument(level = "debug", skip(self, _ctx, sql, params), fields(tx_id = %tx_id))]
    async fn tx_query(
        self,
        _ctx: context::Context,
        tx_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ResultSet, String> {
        let start = Instant::now();
        let result = async {
            self.check_limits(&sql)?;
            let session = self.session(&tx_id)?;
            let guard = session.tx.lock().await;
            let tx = guard.as_ref().ok_or_else(|| format!("{ERR_TX_NOT_FOUND}{tx_id}"))?;
            let result = tx.query(&sql, &params).await?;
            drop(guard);
            session.touch();
            Ok(result)
        }
        .await;
        if let Ok(rs) = &result {
            record_result_bytes(rs.approx_bytes());
        }
        Self::finish_request("tx_query", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, sql, params), fields(tx_id = %tx_id))]
    async fn tx_execute(
        self,
        _ctx: context::Context,
        tx_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ExecuteResult, String> {
        let start = Instant::now();
        let result = async {
            self.check_limits(&sql)?;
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

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tx_id = %tx_id))]
    async fn commit_transaction(self, _ctx: context::Context, tx_id: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async { self.take_session(&tx_id).await?.commit().await }.await;
        Self::finish_request("commit_transaction", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tx_id = %tx_id))]
    async fn rollback_transaction(self, _ctx: context::Context, tx_id: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async { self.take_session(&tx_id).await?.rollback().await }.await;
        Self::finish_request("rollback_transaction", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, sql), fields(tenant_id = %tenant_id))]
    async fn execute_script(self, _ctx: context::Context, tenant_id: String, sql: String) -> Result<(), String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            self.refuse_if_limited("a script")?;
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Write).await?;
            engine.script(&t, &sql).await
        }
        .await;
        Self::finish_request("execute_script", result, start.elapsed())
    }

    // New tenants go to Postgres when it is enabled. A tenant that already
    // has a SQLite file is recorded as SQLite instead: provisioning never
    // moves data (moving is proxydb-migrate's job, §8).
    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn provision_tenant(self, _ctx: context::Context, tenant_id: String) -> Result<(), String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            self.refuse_if_limited("provisioning a tenant")?;
            validate_tenant_id(&tenant_id)?;
            if !self.has_postgres() {
                return Ok(());
            }
            let backend = if self.sqlite.has_file(&tenant_id) { Backend::Sqlite } else { Backend::Postgres };
            self.registry.provision(&tenant_id, backend).await.map(|_| ())
        }
        .await;
        Self::finish_request("provision_tenant", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn tenant_info(self, _ctx: context::Context, tenant_id: String) -> Result<TenantInfo, String> {
        let start = Instant::now();
        let result = async {
            let (t, _) = self.engine_for(&tenant_id).await?;
            Ok(TenantInfo { backend: t.backend.as_str().to_string(), dialect: t.backend.as_str().to_string() })
        }
        .await;
        Self::finish_request("tenant_info", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn tenant_status(self, _ctx: context::Context, tenant_id: String) -> Result<TenantStatus, String> {
        let start = Instant::now();
        let result = async {
            let (t, _) = self.engine_for(&tenant_id).await?;
            Ok(TenantStatus { backend: t.backend.as_str().to_string(), state: t.state.clone(), maintenance: t.maintenance.clone() })
        }
        .await;
        Self::finish_request("tenant_status", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, request), fields(tenant_id = %tenant_id))]
    async fn set_maintenance(self, _ctx: context::Context, tenant_id: String, request: MaintenanceRequest) -> Result<(), String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            if tenant_id == self.access.control_plane_tenant {
                return Err(format!(
                    "{ERR_VALIDATION}{tenant_id} is the control plane every sign-in reads; its window is a platform one (§8b)"
                ));
            }
            self.registry.set_maintenance(&tenant_id, &request).await?;
            tracing::warn!(actor = %request.actor, mode = %request.mode, reason = %request.reason, "maintenance set");
            Ok(())
        }
        .await;
        Self::finish_request("set_maintenance", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, schema), fields(tenant_id = %tenant_id))]
    async fn engine_preflight(
        self,
        _ctx: context::Context,
        tenant_id: String,
        target: String,
        schema: TargetSchema,
    ) -> Result<Preflight, String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            let preflight_hash = self.move_fingerprint(&tenant_id, &target).await?;
            let report = self.run_move(&tenant_id, &target, &schema, false).await?;
            Ok(Preflight { report, preflight_hash })
        }
        .await;
        Self::finish_request("engine_preflight", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, schema), fields(tenant_id = %tenant_id))]
    async fn engine_migrate(
        self,
        _ctx: context::Context,
        tenant_id: String,
        target: String,
        schema: TargetSchema,
        preflight_hash: String,
    ) -> Result<String, String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            // The operator agreed to the preflight; anything written since is
            // a different move.
            if self.move_fingerprint(&tenant_id, &target).await? != preflight_hash {
                return Err(format!("{ERR_VALIDATION}the tenant changed since its preflight; preflight it again"));
            }
            let job = EngineJob {
                job_id: format!("mv_{}", Uuid::new_v4().simple()),
                tenant_id: tenant_id.clone(),
                target,
                state: "running".into(),
                report: None,
                error: None,
                started_at_ms: now_millis() as i64,
                finished_at_ms: None,
            };
            self.record_job(&job).await?;
            let server = self.clone();
            let job_id = job.job_id.clone();
            tokio::spawn(async move {
                let outcome = server.run_move(&job.tenant_id, &job.target, &schema, true).await;
                let mut done = job;
                match outcome {
                    Ok(report) if report.blockers.is_empty() => {
                        done.state = "done".into();
                        done.report = Some(report);
                    }
                    Ok(report) => {
                        done.state = "failed".into();
                        done.error = Some(report.blockers.join("; "));
                        done.report = Some(report);
                    }
                    Err(e) => {
                        done.state = "failed".into();
                        done.error = Some(e);
                    }
                }
                if let Err(e) = server.record_job(&done).await {
                    tracing::error!(error = %e, job_id = %done.job_id, "could not record a finished move");
                }
            });
            Ok(job_id)
        }
        .await;
        Self::finish_request("engine_migrate", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(job_id = %job_id))]
    async fn engine_job(self, _ctx: context::Context, job_id: String) -> Result<EngineJob, String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            self.engine_job_row(job_id).await
        }
        .await;
        Self::finish_request("engine_job", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn clear_maintenance(self, _ctx: context::Context, tenant_id: String, actor: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            let (t, _) = self.engine_for(&tenant_id).await?;
            if t.state == "migrating" {
                return Err(format!("{ERR_VALIDATION}{tenant_id} is being moved; cancel the move or let it finish first"));
            }
            self.registry.clear_maintenance(&tenant_id).await?;
            tracing::warn!(%actor, "maintenance lifted");
            Ok(())
        }
        .await;
        Self::finish_request("clear_maintenance", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, statements, key), fields(tenant_id = %tenant_id, statement_count = statements.len()))]
    async fn execute_batch_keyed(
        self,
        _ctx: context::Context,
        tenant_id: String,
        statements: Vec<(String, Vec<ProxyValue>)>,
        key: String,
    ) -> Result<BatchResult, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            validate_commit_key(&key)?;
            for (sql, _) in &statements {
                self.check_limits(sql)?;
            }
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Write).await?;
            if statements.len() > MAX_BATCH_STATEMENTS {
                return Err(format!(
                    "{ERR_VALIDATION}batch of {} statements exceeds the {MAX_BATCH_STATEMENTS}-statement limit",
                    statements.len()
                ));
            }
            let n = statements.len();
            let now = crate::util::now_millis() as i64;
            let mut all = statements;
            all.push((COMMITS_TABLE_SQL.into(), vec![]));
            if self.claim_commit_prune(&tenant_id) {
                let cutoff = now - self.commit_key_ttl.as_millis() as i64;
                all.push((COMMITS_PRUNE_SQL.into(), vec![ProxyValue::Integer(cutoff)]));
            }
            all.push((COMMITS_INSERT_SQL.into(), vec![ProxyValue::Text(key.clone()), ProxyValue::Integer(now)]));
            let total = all.len();
            match engine.batch(&t, &all).await {
                Ok(mut b) => {
                    b.results.truncate(n);
                    Ok(b)
                }
                Err(e) if is_used_key(&e) => Err(format!(
                    "{ERR_SQL}commit key {key} was already used: the batch that carried it committed, and this one wrote nothing"
                )),
                // Count only the caller's statements in "statement i of n".
                Err(e) => Err(e.replace(&format!(" of {total})"), &format!(" of {n})"))),
            }
        }
        .await;
        if let Ok(b) = &result {
            record_result_bytes(b.results.iter().map(ResultSet::approx_bytes).sum());
        }
        Self::finish_request("execute_batch_keyed", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, key), fields(tenant_id = %tenant_id))]
    async fn commit_status(self, _ctx: context::Context, tenant_id: String, key: String) -> Result<CommitStatus, String> {
        let start = Instant::now();
        let _admitted = self.admit().await;
        let result = async {
            validate_commit_key(&key)?;
            let (t, engine) = self.engine_for_access(&tenant_id, Access::Read(COMMITS_LOOKUP_SQL)).await?;
            let lookup = (COMMITS_LOOKUP_SQL.to_string(), vec![ProxyValue::Text(key)]);
            // Through the write path, as a one-statement batch: it waits for
            // the tenant's writer, so a batch still running (its caller gone)
            // has finished, one way or the other, before the answer. On
            // Postgres that also reads the primary, never a lagging replica.
            // A tenant whose writes are refused (read_only) is read directly.
            let rows = match engine.batch(&t, std::slice::from_ref(&lookup)).await {
                Ok(mut b) => b.results.pop().map(|r| r.rows).unwrap_or_default(),
                Err(e) if is_missing_commits_table(&e) => return Ok(CommitStatus::Unknown),
                Err(_) => match engine.query(&t, &lookup.0, &lookup.1).await {
                    Ok(r) => r.rows,
                    Err(e) if is_missing_commits_table(&e) => return Ok(CommitStatus::Unknown),
                    Err(e) => return Err(e),
                },
            };
            Ok(match rows.first().and_then(|r| r.first()) {
                Some(ProxyValue::Integer(at_ms)) => CommitStatus::Committed { at_ms: *at_ms },
                _ => CommitStatus::Unknown,
            })
        }
        .await;
        Self::finish_request("commit_status", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx, request), fields(tenant_id = %tenant_id))]
    async fn external_register(self, _ctx: context::Context, tenant_id: String, request: ExternalRequest) -> Result<ExternalReport, String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            self.register_external(&tenant_id, &request).await
        }
        .await;
        Self::finish_request("external_register", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn external_status(self, _ctx: context::Context, tenant_id: String) -> Result<ExternalReport, String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            self.external_report(&tenant_id).await
        }
        .await;
        Self::finish_request("external_status", result, start.elapsed())
    }

    #[tracing::instrument(level = "debug", skip(self, _ctx), fields(tenant_id = %tenant_id))]
    async fn external_remove(self, _ctx: context::Context, tenant_id: String) -> Result<(), String> {
        let start = Instant::now();
        let result = async {
            self.require_admin()?;
            validate_tenant_id(&tenant_id)?;
            self.remove_external(&tenant_id).await
        }
        .await;
        Self::finish_request("external_remove", result, start.elapsed())
    }
}

// ---------------------------------------------------------
// Commit keys (lean-runtime C)
// ---------------------------------------------------------
// A keyed batch carries three more statements, after the caller's and in
// the same transaction: the table (cheap when it exists, and it follows a
// tenant across an engine move), an hourly prune, and the key itself. `$n`
// placeholders work on both engines.
pub(crate) const COMMITS_TABLE_SQL: &str =
    "CREATE TABLE IF NOT EXISTS _proxydb_commits (commit_key TEXT PRIMARY KEY, at_ms BIGINT NOT NULL)";
const COMMITS_PRUNE_SQL: &str = "DELETE FROM _proxydb_commits WHERE at_ms < $1";
const COMMITS_INSERT_SQL: &str = "INSERT INTO _proxydb_commits (commit_key, at_ms) VALUES ($1, $2)";
const COMMITS_LOOKUP_SQL: &str = "SELECT at_ms FROM _proxydb_commits WHERE commit_key = $1";
const COMMIT_PRUNE_EVERY: Duration = Duration::from_secs(3600);

fn validate_commit_key(key: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > 128 || !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(format!("{ERR_VALIDATION}a commit key is 1 to 128 printable ASCII characters"));
    }
    Ok(())
}

// The key's INSERT hit an existing key: SQLite's and Postgres's wording.
fn is_used_key(e: &str) -> bool {
    e.contains("_proxydb_commits") && (e.contains("UNIQUE constraint failed") || e.contains("duplicate key"))
}

fn is_missing_commits_table(e: &str) -> bool {
    e.contains("_proxydb_commits") && (e.contains("no such table") || e.contains("does not exist"))
}

impl ProxyServer {
    // Whether this tenant's old keys are due a prune; claims the prune if so.
    fn claim_commit_prune(&self, tenant_id: &str) -> bool {
        let now = Instant::now();
        let mut due = false;
        self.commit_prunes
            .entry(tenant_id.to_string())
            .and_modify(|at| {
                if now.duration_since(*at) >= COMMIT_PRUNE_EVERY {
                    *at = now;
                    due = true;
                }
            })
            .or_insert_with(|| {
                due = true;
                now
            });
        due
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
/// Each request runs in its own task, so a panic fails that one request
/// instead of unwinding through every connection into `main` and ending
/// the process. A panicked request sends no response: its caller waits
/// for its deadline, and `proxydb_request_panics_total` counts it. tarpc
/// enforces the deadline inside the request future, so that moves into the
/// task with it.
///
/// Awaiting the returned future drains the channel: it resolves once the
/// client disconnects and every in-flight request has finished, which is
/// what graceful shutdown relies on. Dropping it (the shutdown grace has run
/// out) aborts the requests still running, as before they were tasks.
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
        .for_each_concurrent(None, |request| async move {
            let _inflight = InFlight::start();
            let mut task = AbortOnDrop(tokio::spawn(request));
            if let Err(e) = (&mut task.0).await {
                if e.is_panic() {
                    metrics::counter!("proxydb_request_panics_total").increment(1);
                    tracing::error!(error = %e, "a request panicked; it gets no response, and the server carries on");
                }
            }
        })
        .await;
}

/// Sets SQLite's process-wide soft heap limit (`PROXYDB_SQLITE_HEAP_MB`):
/// past it, page caches recycle their own pages instead of growing.
///
/// A connection is opened first, so SQLite's initialisation (and the
/// threading check that comes with it) happens before the limit is set.
pub async fn set_sqlite_heap_limit(bytes: u64) -> Result<(), String> {
    rusqlite::Connection::open_in_memory().map_err(|e| format!("{ERR_DB_BUILD}{e}"))?;
    // SAFETY: a plain setter on SQLite's global allocator state, after libsql
    // has initialised it.
    unsafe {
        rusqlite::ffi::sqlite3_soft_heap_limit64(bytes as i64);
    }
    Ok(())
}

// How big answers are (lean-runtime L0): what the result cap is chosen from
// (D12). Bytes as `ResultSet::approx_bytes` counts them.
fn record_result_bytes(bytes: usize) {
    metrics::histogram!("proxydb_result_bytes").record(bytes as f64);
}

// Requests waiting for a slot under PROXYDB_MAX_INFLIGHT.
struct Queued;

impl Queued {
    fn start() -> Self {
        metrics::gauge!("proxydb_queued_requests").increment(1.0);
        Queued
    }
}

impl Drop for Queued {
    fn drop(&mut self) {
        metrics::gauge!("proxydb_queued_requests").decrement(1.0);
    }
}

// Requests being served right now, across every connection.
struct InFlight;

impl InFlight {
    fn start() -> Self {
        metrics::gauge!("proxydb_inflight_requests").increment(1.0);
        InFlight
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        metrics::gauge!("proxydb_inflight_requests").decrement(1.0);
    }
}

// A spawned request outlives the future that awaits it unless it is
// aborted: this keeps "dropping the connection cancels its requests".
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
const PANIC_FOR_TEST: &str = "-- proxydb test: panic";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DatabaseProxy as _, DatabaseProxyClient};
    use tarpc::{client, server::BaseChannel};

    #[tokio::test]
    async fn a_panicking_request_fails_alone() {
        let dir = tempfile::tempdir().unwrap();
        let proxy = ProxyServer::new(dir.path());
        let (client_transport, server_transport) = tarpc::transport::channel::unbounded();
        tokio::spawn(serve_connection(BaseChannel::with_defaults(server_transport), proxy));
        let client = DatabaseProxyClient::new(client::Config::default(), client_transport).spawn();

        let mut ctx = context::current();
        ctx.deadline = Instant::now() + Duration::from_millis(300);
        let lost = client.execute_query(ctx, "tenant".into(), PANIC_FOR_TEST.into(), vec![]).await;
        assert!(lost.is_err(), "a panicked request gets no response: {lost:?}");

        // The same channel, and the server behind it, still answer.
        let rs = client
            .execute_query(context::current(), "tenant".into(), "SELECT 1".into(), vec![])
            .await
            .expect("rpc call")
            .expect("query");
        assert_eq!(rs.rows.len(), 1);
    }
}
