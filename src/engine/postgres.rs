// ---------------------------------------------------------
// The Postgres engine: one schema and one role per tenant
// ---------------------------------------------------------
// docs/plan/postgres.md §2–§7. Every statement runs on a pooled connection
// that has first been pointed at the tenant: `SET ROLE` to the tenant's role
// (so another tenant's tables are out of reach even by qualified name) and
// `search_path` to its schema then `proxydb_fn`. Every write takes the
// tenant's advisory lock, which keeps SQLite's one-writer-per-tenant
// guarantee that works-core's numbering and ledger hash chain rely on.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::DashMap;
use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, RecyclingMethod};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::types::{IsNull, ToSql, Type};
use tokio_postgres::{Row, Statement};

use super::translate;
use super::translate::reads_only;
use super::{Engine, EngineTx};
use crate::registry::TenantRef;
use crate::{
    BatchResult, ExecuteResult, ProxyValue, ResultSet, ERR_DB_CONNECT, ERR_SQL, ERR_TX_BEGIN, ERR_TX_COMMIT,
    ERR_TX_ROLLBACK, ERR_VALIDATION,
};

/// proxydb's advisory-lock namespace: the first key of every tenant lock.
const LOCK_NAMESPACE: i32 = 7340;

#[derive(Debug, Clone)]
pub struct PgSettings {
    pub primary_url: String,
    pub write_pool_max: usize,
    pub tenant_concurrency: usize,
    pub statement_timeout_ms: u64,
    pub idle_in_transaction_timeout_ms: u64,
    /// The bridge rules in translate.rs (`PROXYDB_PG_TRANSLATE`). The
    /// placeholder rewrite is always on.
    pub translate: bool,
    /// Read replicas (`PROXYDB_PG_REPLICA_URLS`, §4). Empty: reads use the primary.
    pub replica_urls: Vec<String>,
    pub read_pool_max: usize,
    /// A replica further behind than this is out of rotation.
    pub max_replica_lag_ms: u64,
    pub read_routing: ReadRouting,
    /// A replica read slower than this is abandoned and answered by the
    /// primary, and the replica rests (§4: a slow replica costs a read a
    /// moment, never an outage).
    pub replica_read_timeout_ms: u64,
}

/// One more Postgres cluster beside the default (lean-runtime L6): a
/// primary and its replicas. Everything else comes from the default's
/// [`PgSettings`]. `PROXYDB_PG_CLUSTERS` lists them as
/// `name=postgres://…|replicas=postgres://…,postgres://…;name2=…`.
#[derive(Debug, Clone, PartialEq)]
pub struct ClusterSpec {
    pub name: String,
    pub primary_url: String,
    pub replica_urls: Vec<String>,
}

impl ClusterSpec {
    pub fn parse_list(s: &str) -> Result<Vec<ClusterSpec>, String> {
        let mut out = Vec::new();
        for part in s.split(';').map(str::trim).filter(|p| !p.is_empty()) {
            let (name, rest) = part.split_once('=').ok_or_else(|| format!("PROXYDB_PG_CLUSTERS: {part:?} is not name=url"))?;
            let mut fields = rest.split('|');
            let primary_url = fields.next().unwrap_or_default().trim().to_string();
            let mut replica_urls = Vec::new();
            for f in fields {
                match f.trim().split_once('=') {
                    Some(("replicas", list)) => {
                        replica_urls.extend(list.split(',').map(str::trim).filter(|u| !u.is_empty()).map(String::from))
                    }
                    _ => return Err(format!("PROXYDB_PG_CLUSTERS: unknown field {f:?} for {name}")),
                }
            }
            if primary_url.is_empty() {
                return Err(format!("PROXYDB_PG_CLUSTERS: {name} has no URL"));
            }
            out.push(ClusterSpec { name: name.trim().to_string(), primary_url, replica_urls });
        }
        Ok(out)
    }
}

/// `PROXYDB_PG_READ_ROUTING` (§4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadRouting {
    /// Every read on the primary: the kill switch.
    Primary,
    /// Reads on a replica that has replayed the tenant's last write.
    Fenced,
    /// Reads on any healthy replica, fence or not. Tests only.
    Replica,
}

impl ReadRouting {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "primary" => Ok(ReadRouting::Primary),
            "fenced" => Ok(ReadRouting::Fenced),
            "replica" => Ok(ReadRouting::Replica),
            other => Err(format!("PROXYDB_PG_READ_ROUTING must be primary, fenced or replica, not {other:?}")),
        }
    }
}

/// Builds the primary pool. Every connection starts in UTC with the
/// timeouts set, and is reset on its way back into use.
/// At least two connections: provisioning a tenant holds two at once, so a
/// pool of one waits on itself forever.
pub fn primary_pool(s: &PgSettings) -> Result<Pool, String> {
    pool_for(&s.primary_url, s.write_pool_max.max(2), s)
}

fn pool_for(url: &str, max: usize, s: &PgSettings) -> Result<Pool, String> {
    let mut cfg = tokio_postgres::Config::from_str(url).map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
    cfg.options(format!(
        "-c TimeZone=UTC -c statement_timeout={} -c idle_in_transaction_session_timeout={}",
        s.statement_timeout_ms, s.idle_in_transaction_timeout_ms
    ));
    let manager = Manager::from_config(
        cfg,
        tokio_postgres::NoTls,
        // No reset on checkout: every tenant setting is `SET LOCAL`, so it
        // ends with its transaction and a connection's session state never
        // changes. A connection abandoned mid-transaction is rolled back by
        // `Lease`'s Drop before it returns to the pool.
        ManagerConfig { recycling_method: RecyclingMethod::Fast },
    );
    Pool::builder(manager).max_size(max).build().map_err(|e| format!("{ERR_DB_CONNECT}{e}"))
}

/// A pool on a customer's server (L7): TLS required and verified against
/// `ca_pem` (the host name included), whatever the URL's `sslmode` says,
/// and a short connect timeout so an unreachable server fails a request
/// before its checkout deadline.
pub(crate) fn external_pool(url: &str, ca_pem: &str, max: usize, s: &PgSettings) -> Result<Pool, String> {
    let mut cfg = tokio_postgres::Config::from_str(url).map_err(|e| format!("{ERR_VALIDATION}the URL: {e}"))?;
    cfg.ssl_mode(tokio_postgres::config::SslMode::Require);
    cfg.connect_timeout(EXTERNAL_CONNECT_TIMEOUT);
    cfg.options(format!(
        "-c TimeZone=UTC -c statement_timeout={} -c idle_in_transaction_session_timeout={}",
        s.statement_timeout_ms, s.idle_in_transaction_timeout_ms
    ));
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    let mut found = 0;
    for cert in rustls_pemfile::certs(&mut ca_pem.as_bytes()) {
        let cert = cert.map_err(|e| format!("{ERR_VALIDATION}the CA: {e}"))?;
        roots.add(cert).map_err(|e| format!("{ERR_VALIDATION}the CA: {e}"))?;
        found += 1;
    }
    if found == 0 {
        return Err(format!("{ERR_VALIDATION}the CA has no PEM certificate"));
    }
    let tls = tokio_rustls::rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let manager = Manager::from_config(
        cfg,
        tokio_postgres_rustls::MakeRustlsConnect::new(tls),
        ManagerConfig { recycling_method: RecyclingMethod::Fast },
    );
    Pool::builder(manager).max_size(max.max(1)).build().map_err(|e| format!("{ERR_DB_CONNECT}{e}"))
}

pub(crate) const EXTERNAL_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Fails requests fast after an external server stops answering (L7), so
/// one customer's dead server ties up nobody's time: after `threshold`
/// connect failures in a row, requests fail at once for `backoff`; then one
/// is let through to try again.
pub(crate) struct Breaker {
    failures: AtomicU64,
    open_until_ms: AtomicU64,
    backoff_ms: AtomicU64,
    last_error: std::sync::Mutex<Option<String>>,
}

const BREAKER_THRESHOLD: u64 = 3;

impl Breaker {
    fn new(backoff: Duration) -> Self {
        Breaker {
            failures: AtomicU64::new(0),
            open_until_ms: AtomicU64::new(0),
            backoff_ms: AtomicU64::new(backoff.as_millis() as u64),
            last_error: std::sync::Mutex::new(None),
        }
    }
    pub(crate) fn is_open(&self) -> bool {
        now_ms() < self.open_until_ms.load(Ordering::Relaxed)
    }
    pub(crate) fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }
    fn failed(&self, e: &str) {
        *self.last_error.lock().unwrap() = Some(e.to_string());
        if self.failures.fetch_add(1, Ordering::Relaxed) + 1 >= BREAKER_THRESHOLD {
            self.open_until_ms.store(now_ms() + self.backoff_ms.load(Ordering::Relaxed), Ordering::Relaxed);
            self.failures.store(0, Ordering::Relaxed);
            metrics::counter!("proxydb_pg_external_breaker_opened_total").increment(1);
        }
    }
    fn succeeded(&self) {
        self.failures.store(0, Ordering::Relaxed);
    }
}

// "0/42AD538" -> its position in the WAL.
fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.trim().split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

// ---------------------------------------------------------
// Read replicas and the read-your-writes fence (§4)
// ---------------------------------------------------------
enum ReadRoute {
    Done(Result<ResultSet, String>),
    Primary { refused: bool },
}

struct Replica {
    name: String,
    pool: Pool,
    replay_lsn: AtomicU64,
    lag_ms: AtomicU64,
    up: AtomicBool,
    // Out of rotation until then (ms since the epoch) after a timeout or an
    // error, whatever the poller says meanwhile.
    resting_until: AtomicU64,
}

// How long a replica rests after it failed or timed out a read.
const REPLICA_REST: Duration = Duration::from_secs(5);

fn now_ms() -> u64 {
    crate::util::now_millis()
}

impl Replica {
    fn rest(&self) {
        self.resting_until.store(now_ms() + REPLICA_REST.as_millis() as u64, Ordering::Relaxed);
        metrics::counter!("proxydb_replica_rested_total", "replica" => self.name.clone()).increment(1);
    }

    fn resting(&self) -> bool {
        now_ms() < self.resting_until.load(Ordering::Relaxed)
    }
}

/// Per tenant, the WAL position of its last committed write. A read may go
/// to a replica only once that replica has replayed past it.
pub(crate) struct Fences {
    map: DashMap<String, (u64, Instant)>,
    // How long a fence matters: after max lag + 1 s, any replica in rotation
    // has replayed it.
    horizon: Duration,
}

impl Fences {
    fn record(&self, tenant: &str, lsn: u64) {
        let mut e = self.map.entry(tenant.to_string()).or_insert((0, Instant::now()));
        e.0 = e.0.max(lsn);
        e.1 = Instant::now();
    }

    fn required(&self, tenant: &str) -> u64 {
        match self.map.get(tenant) {
            Some(e) if e.1.elapsed() < self.horizon => e.0,
            _ => 0,
        }
    }
}

pub(crate) struct PostgresEngine {
    pool: Pool,
    translate: bool,
    tenant_concurrency: usize,
    tenant_permits: DashMap<String, Arc<Semaphore>>,
    replicas: Vec<Arc<Replica>>,
    routing: ReadRouting,
    max_lag_ms: u64,
    read_timeout: Duration,
    fences: Arc<Fences>,
    // How long a request waits for its tenant permit and a pooled
    // connection together (ms), before it is refused (lean-runtime phase R).
    checkout_timeout_ms: AtomicU64,
    max_result_bytes: std::sync::atomic::AtomicUsize,
    replica_poll_ms: Arc<AtomicU64>,
    // External clusters only (L7).
    breaker: Option<Breaker>,
}

/// The default wait for a pooled connection: under the 10 s a tarpc caller
/// waits by default, so the caller hears why from proxydb, not a deadline.
pub const DEFAULT_CHECKOUT_TIMEOUT: Duration = Duration::from_secs(5);

impl PostgresEngine {
    pub(crate) fn new(pool: Pool, settings: &PgSettings) -> Result<Self, String> {
        let mut replicas = Vec::new();
        for url in &settings.replica_urls {
            let cfg = tokio_postgres::Config::from_str(url).map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
            let name = format!(
                "{}:{}",
                cfg.get_hosts().first().map(|h| format!("{h:?}")).unwrap_or_default(),
                cfg.get_ports().first().copied().unwrap_or(5432)
            );
            replicas.push(Arc::new(Replica {
                name,
                pool: pool_for(url, settings.read_pool_max, settings)?,
                replay_lsn: AtomicU64::new(0),
                lag_ms: AtomicU64::new(u64::MAX),
                up: AtomicBool::new(false),
                resting_until: AtomicU64::new(0),
            }));
        }
        let fences = Arc::new(Fences {
            map: DashMap::new(),
            horizon: Duration::from_millis(settings.max_replica_lag_ms) + Duration::from_secs(1),
        });
        let poll_ms = Arc::new(AtomicU64::new(25));
        if !replicas.is_empty() {
            tokio::spawn(poll_replicas(pool.clone(), replicas.clone(), poll_ms.clone()));
        }
        Ok(PostgresEngine {
            pool,
            translate: settings.translate,
            tenant_concurrency: settings.tenant_concurrency.max(1),
            tenant_permits: DashMap::new(),
            replicas,
            routing: settings.read_routing,
            max_lag_ms: settings.max_replica_lag_ms,
            read_timeout: Duration::from_millis(settings.replica_read_timeout_ms.max(1)),
            fences,
            checkout_timeout_ms: AtomicU64::new(DEFAULT_CHECKOUT_TIMEOUT.as_millis() as u64),
            max_result_bytes: std::sync::atomic::AtomicUsize::new(0),
            replica_poll_ms: poll_ms,
            breaker: None,
        })
    }

    /// The engine of an external cluster (L7): no replicas, and a circuit
    /// breaker in front of its pool.
    pub(crate) fn external(pool: Pool, settings: &PgSettings, backoff: Duration) -> Result<Self, String> {
        let settings = PgSettings { replica_urls: vec![], ..settings.clone() };
        let mut engine = Self::new(pool, &settings)?;
        engine.breaker = Some(Breaker::new(backoff));
        Ok(engine)
    }

    pub(crate) fn breaker(&self) -> Option<&Breaker> {
        self.breaker.as_ref()
    }

    /// Takes the request limits another engine was given (with_tuning,
    /// the checkout timeout): for an engine built after them.
    pub(crate) fn copy_limits_from(&self, other: &PostgresEngine) {
        self.set_max_result_bytes(other.max_result_bytes());
        self.set_checkout_timeout(Duration::from_millis(other.checkout_timeout_ms.load(Ordering::Relaxed)));
        self.replica_poll_ms.store(other.replica_poll_ms.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    // Closes pooled connections idle longer than `idle`, on the primary and
    // every replica, and forgets per-tenant permits nobody holds and fences
    // past their horizon (lean-runtime L1). Returns how many connections
    // closed. Only idle connections are in the pool's slots, so one in use is
    // never touched.
    pub(crate) fn reap_idle(&self, idle: Duration) -> usize {
        let mut closed = self.pool.retain(|_, m| m.last_used() < idle).removed.len();
        for r in &self.replicas {
            closed += r.pool.retain(|_, m| m.last_used() < idle).removed.len();
        }
        let full = self.tenant_concurrency;
        self.tenant_permits.retain(|_, sem| Arc::strong_count(sem) > 1 || sem.available_permits() < full);
        let horizon = self.fences.horizon;
        self.fences.map.retain(|_, (_, at)| at.elapsed() < horizon);
        closed
    }

    pub(crate) fn set_replica_poll(&self, every: Duration) {
        self.replica_poll_ms.store(every.as_millis().max(1) as u64, Ordering::Relaxed);
    }

    pub(crate) fn set_max_result_bytes(&self, max: usize) {
        self.max_result_bytes.store(max, Ordering::Relaxed);
    }

    fn max_result_bytes(&self) -> usize {
        self.max_result_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn set_checkout_timeout(&self, timeout: Duration) {
        self.checkout_timeout_ms.store(timeout.as_millis().max(1) as u64, Ordering::Relaxed);
    }

    fn fenced(&self) -> bool {
        !self.replicas.is_empty()
    }

    // The replica a read for `t` may use, or why it must use the primary.
    fn pick_replica(&self, t: &TenantRef) -> Result<Arc<Replica>, &'static str> {
        if self.replicas.is_empty() {
            return Err("no_replicas");
        }
        let need = if self.routing == ReadRouting::Fenced { self.fences.required(&t.id) } else { 0 };
        let mut reason = "down";
        let mut best: Option<(usize, &Arc<Replica>)> = None;
        for r in &self.replicas {
            if !r.up.load(Ordering::Relaxed) || r.resting() {
                continue;
            }
            if r.lag_ms.load(Ordering::Relaxed) > self.max_lag_ms {
                reason = "lagging";
                continue;
            }
            if r.replay_lsn.load(Ordering::Relaxed) < need {
                reason = "fenced";
                continue;
            }
            let status = r.pool.status();
            let busy = status.size.saturating_sub(status.available);
            if best.is_none_or(|(b, _)| busy < b) {
                best = Some((busy, r));
            }
        }
        best.map(|(_, r)| r.clone()).ok_or(reason)
    }

    // One tenant may hold at most `tenant_concurrency` connections, so a busy
    // tenant cannot take the whole shared pool.
    // Waiting for both is bounded: past the timeout the request is refused
    // with `ERR_DB_CONNECT`, saying which of the two it was waiting for.
    async fn checkout(&self, t: &TenantRef) -> Result<Lease, String> {
        let sem = self
            .tenant_permits
            .entry(t.id.clone())
            .or_insert_with(|| Arc::new(Semaphore::new(self.tenant_concurrency)))
            .clone();
        let timeout_ms = self.checkout_timeout_ms.load(Ordering::Relaxed);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        let permit = match tokio::time::timeout_at(deadline, sem.acquire_owned()).await {
            Ok(permit) => permit.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?,
            Err(_) => {
                metrics::counter!("proxydb_pg_checkout_timeouts_total", "waiting_for" => "tenant").increment(1);
                return Err(format!(
                    "{ERR_DB_CONNECT}this tenant already has {} connections busy; none freed within {timeout_ms} ms",
                    self.tenant_concurrency
                ));
            }
        };
        if let Some(b) = &self.breaker {
            if b.is_open() {
                return Err(format!(
                    "{ERR_DB_CONNECT}external database unreachable: {}",
                    b.last_error().unwrap_or_default()
                ));
            }
        }
        let client = match tokio::time::timeout_at(deadline, self.pool.get()).await {
            Ok(Ok(client)) => {
                if let Some(b) = &self.breaker {
                    b.succeeded();
                }
                client
            }
            Ok(Err(e)) => {
                let e = pg_pool_err(&e);
                if let Some(b) = &self.breaker {
                    b.failed(&e);
                    return Err(format!("{ERR_DB_CONNECT}external database unreachable: {e}"));
                }
                return Err(format!("{ERR_DB_CONNECT}{e}"));
            }
            Err(_) => {
                metrics::counter!("proxydb_pg_checkout_timeouts_total", "waiting_for" => "pool").increment(1);
                let status = self.pool.status();
                return Err(format!(
                    "{ERR_DB_CONNECT}connection pool busy ({} of {} in use); none freed within {timeout_ms} ms",
                    status.size.saturating_sub(status.available),
                    status.max_size
                ));
            }
        };
        Ok(Lease { client: Some(client), _permit: Some(permit), open: false })
    }

    fn sql(&self, sql: &str) -> String {
        let sql = if self.translate {
            let (out, fired) = translate::bridge(sql);
            for rule in fired {
                metrics::counter!("proxydb_translate_total", "rule" => rule).increment(1);
            }
            out
        } else {
            sql.to_string()
        };
        translate::placeholders(&sql)
    }
}

// Every 25 ms: where the primary's WAL is, how far each replica has
// replayed it, and how long ago that was. A replica that cannot be reached is
// down until it answers again.
async fn poll_replicas(primary: Pool, replicas: Vec<Arc<Replica>>, every_ms: Arc<AtomicU64>) {
    loop {
        // PROXYDB_PG_REPLICA_POLL_MS (lean-runtime L2): slower polling means
        // more fenced reads fall back to the primary, never a stale read.
        tokio::time::sleep(Duration::from_millis(every_ms.load(Ordering::Relaxed).max(1))).await;
        let primary_lsn = match primary.get().await {
            Ok(c) => c
                .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
                .await
                .ok()
                .and_then(|r| parse_lsn(r.get::<_, &str>(0))),
            Err(_) => None,
        };
        for r in &replicas {
            let probe = async {
                let c = r.pool.get().await.ok()?;
                let row = c
                    .query_one(
                        "SELECT pg_last_wal_replay_lsn()::text,
                                COALESCE(extract(epoch FROM now() - pg_last_xact_replay_timestamp()) * 1000, 0)::float8",
                        &[],
                    )
                    .await
                    .ok()?;
                Some((parse_lsn(row.get::<_, &str>(0))?, row.get::<_, f64>(1)))
            };
            match tokio::time::timeout(Duration::from_secs(1), probe).await {
                Ok(Some((replay, since_ms))) => {
                    // Caught up: no lag, however long since the last
                    // transaction it replayed. Behind: the time since then.
                    let lag = if primary_lsn.is_some_and(|p| replay >= p) { 0 } else { since_ms.max(0.0) as u64 };
                    r.replay_lsn.store(replay, Ordering::Relaxed);
                    r.lag_ms.store(lag, Ordering::Relaxed);
                    r.up.store(true, Ordering::Relaxed);
                    metrics::gauge!("proxydb_replica_lag_seconds", "replica" => r.name.clone()).set(lag as f64 / 1000.0);
                    metrics::gauge!("proxydb_replica_up", "replica" => r.name.clone()).set(1.0);
                }
                _ => {
                    r.up.store(false, Ordering::Relaxed);
                    metrics::gauge!("proxydb_replica_up", "replica" => r.name.clone()).set(0.0);
                }
            }
        }
    }
}

// The statements that point a connection at a tenant, all `LOCAL` to a
// transaction so they end with it. A write also takes the tenant lock. If any
// of them fails the transaction is aborted, so a statement sent behind them
// can never run as anyone but the tenant.
/// `SET LOCAL ROLE` to the tenant's role, except on an external cluster
/// (L7), where the customer's login owns the one tenant's schema and there
/// is no other tenant to wall off.
pub(crate) fn set_role(schema: &str, cluster: &str) -> String {
    if crate::registry::is_external(cluster) {
        String::new()
    } else {
        format!("SET LOCAL ROLE \"{schema}\"; ")
    }
}

fn read_prelude(t: &TenantRef) -> String {
    format!("BEGIN; {1}SET LOCAL search_path TO \"{0}\", proxydb_fn", t.schema, set_role(&t.schema, &t.cluster))
}

// For SQL that looks like a read. READ ONLY makes Postgres enforce it, so
// committing in the background is safe; a statement that writes after all
// (`WITH w AS (INSERT …) SELECT …`) is refused, and run again as a write.
fn read_only_prelude(t: &TenantRef) -> String {
    format!("BEGIN READ ONLY; {1}SET LOCAL search_path TO \"{0}\", proxydb_fn", t.schema, set_role(&t.schema, &t.cluster))
}

fn is_read_only_refusal(e: &str) -> bool {
    e.contains("read-only transaction")
}

fn write_prelude(t: &TenantRef) -> String {
    format!(
        "BEGIN ISOLATION LEVEL READ COMMITTED; {2}SET LOCAL search_path TO \"{0}\", proxydb_fn; \
         SELECT pg_advisory_xact_lock({LOCK_NAMESPACE}, {1})",
        t.schema,
        t.lock_key,
        set_role(&t.schema, &t.cluster)
    )
}


// Sends the prelude and the work together — one round trip when the
// statement is already prepared. The prelude is polled first, so it reaches
// Postgres before anything the work sends.
async fn pipelined<T>(
    client: &Object,
    prelude: &str,
    work: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let (pre, out) = futures::future::join(client.batch_execute(prelude), work).await;
    pre.map_err(|e| pg_err(ERR_TX_BEGIN, e))?;
    out
}

// ---------------------------------------------------------
// A checked-out connection
// ---------------------------------------------------------
// Holds the tenant's concurrency permit for as long as the connection. If it
// is dropped with a transaction still open — a request future cancelled by
// its deadline, a client gone — the transaction is rolled back before the
// connection goes back to the pool, so no tenant lock or half-done write
// outlives the request.
pub(crate) struct Lease {
    client: Option<Object>,
    _permit: Option<OwnedSemaphorePermit>,
    open: bool,
}

impl Lease {
    fn client(&self) -> &Object {
        self.client.as_ref().expect("lease used after it was finished")
    }

    // Marks the transaction open before its BEGIN is sent, so a cancellation
    // from here on rolls it back.
    fn opening(&mut self) -> &Object {
        self.open = true;
        self.client()
    }

    async fn end(&mut self, sql: &str, prefix: &str) -> Result<(), String> {
        let result = self.client().batch_execute(sql).await.map_err(|e| pg_err(prefix, e));
        self.open = false;
        result
    }

    // COMMIT, and with replicas, record where the tenant's last write is in
    // the WAL, in the same round trip (§4).
    async fn commit(&mut self, fences: Option<&Fences>, tenant: &str) -> Result<(), String> {
        let Some(fences) = fences else {
            return self.end("COMMIT", ERR_TX_COMMIT).await;
        };
        // The *insert* position: it includes the commit record just made.
        // pg_current_wal_lsn() is the position already written out, which
        // under asynchronous commit can be before that record, so a replica
        // that replayed exactly that far would not have the write yet.
        let result = self.client().simple_query("COMMIT; SELECT pg_current_wal_insert_lsn()::text").await;
        self.open = false;
        let messages = result.map_err(|e| pg_err(ERR_TX_COMMIT, e))?;
        for m in messages {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = m {
                if let Some(lsn) = row.get(0).and_then(parse_lsn) {
                    fences.record(tenant, lsn);
                }
            }
        }
        Ok(())
    }

    // Finishes the transaction without making the caller wait for it: for
    // reads, whose result is already in hand.
    fn end_in_background(mut self, sql: &'static str) {
        if let Some(client) = self.client.take() {
            self.open = false;
            tokio::spawn(async move {
                if let Err(e) = client.batch_execute(sql).await {
                    tracing::warn!(error = %e, "finishing a read transaction failed");
                }
            });
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.open {
            if let Some(client) = self.client.take() {
                tokio::spawn(async move { rollback_quietly(&client).await });
            }
        }
    }
}

// A pool's failure to connect, with the cause (a TLS or auth error says
// more than "error connecting to server").
fn pg_pool_err(e: &deadpool_postgres::PoolError) -> String {
    use std::error::Error as _;
    let mut text = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        let more = c.to_string();
        if !text.contains(&more) {
            text = format!("{text}: {more}");
        }
        cause = c.source();
    }
    text
}

pub(crate) fn pg_err(prefix: &str, e: tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => format!("{prefix}{}", sqlite_wording(db).unwrap_or_else(|| db.message().to_string())),
        None => format!("{prefix}{e}"),
    }
}

// A constraint violation in SQLite's words. works-core recognises a
// duplicate by "UNIQUE" in the message (and a posting key by the column
// name), so the wording is part of proxydb's error API, like the ERR_
// prefixes. Postgres's structured fields carry what SQLite's text says.
fn sqlite_wording(db: &tokio_postgres::error::DbError) -> Option<String> {
    let table = db.table().unwrap_or_default();
    match db.code().code() {
        "23505" => {
            // DETAIL: Key (a, b)=(1, 2) already exists.
            let cols = db
                .detail()
                .and_then(|d| d.strip_prefix("Key ("))
                .and_then(|d| d.split_once(")="))
                .map(|(cols, _)| cols.split(", ").map(|c| format!("{table}.{c}")).collect::<Vec<_>>().join(", "))
                .unwrap_or_else(|| db.constraint().unwrap_or_default().to_string());
            Some(format!("UNIQUE constraint failed: {cols}"))
        }
        "23502" => Some(format!("NOT NULL constraint failed: {table}.{}", db.column().unwrap_or_default())),
        "23514" => Some(format!("CHECK constraint failed: {}", db.constraint().unwrap_or_default())),
        _ => None,
    }
}

fn sqlstate(e: &tokio_postgres::Error) -> Option<&str> {
    e.code().map(|c| c.code())
}

// ---------------------------------------------------------
// Binding: ProxyValue → the type Postgres inferred (§5)
// ---------------------------------------------------------
#[derive(Debug)]
enum Bound {
    Null,
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Numeric(rust_decimal::Decimal),
    Text(String),
    Bytes(Vec<u8>),
    Bool(bool),
    Json(serde_json::Value),
}

impl ToSql for Bound {
    fn to_sql(&self, ty: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match self {
            Bound::Null => Ok(IsNull::Yes),
            Bound::I16(v) => v.to_sql(ty, out),
            Bound::I32(v) => v.to_sql(ty, out),
            Bound::I64(v) => v.to_sql(ty, out),
            Bound::F32(v) => v.to_sql(ty, out),
            Bound::F64(v) => v.to_sql(ty, out),
            Bound::Numeric(v) => v.to_sql(ty, out),
            Bound::Text(v) => v.to_sql(ty, out),
            Bound::Bytes(v) => v.to_sql(ty, out),
            Bound::Bool(v) => v.to_sql(ty, out),
            Bound::Json(v) => v.to_sql(ty, out),
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    tokio_postgres::types::to_sql_checked!();
}

// SQLite prints a whole REAL as "1.0"; Rust prints "1".
pub(crate) fn real_text(f: f64) -> String {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e15 {
        format!("{f:.1}")
    } else {
        format!("{f}")
    }
}

fn as_decimal(v: &ProxyValue) -> Option<rust_decimal::Decimal> {
    use rust_decimal::Decimal;
    match v {
        ProxyValue::Integer(i) => Some(Decimal::from(*i)),
        // Through its shortest text, so 0.1 binds as exactly 0.1.
        ProxyValue::Real(f) => Decimal::from_str(&format!("{f}")).ok(),
        ProxyValue::Text(s) | ProxyValue::Decimal(s) => Decimal::from_str(s.trim()).ok(),
        _ => None,
    }
}

fn as_integer(v: &ProxyValue) -> Option<i64> {
    match v {
        ProxyValue::Integer(i) => Some(*i),
        ProxyValue::Real(f) if f.fract() == 0.0 && f.is_finite() => Some(*f as i64),
        ProxyValue::Text(s) => s.trim().parse().ok(),
        ProxyValue::Decimal(_) => as_decimal(v).filter(|d| d.fract().is_zero()).and_then(|d| i64::try_from(d).ok()),
        _ => None,
    }
}

fn bind_one(ty: &Type, v: &ProxyValue, n: usize) -> Result<Bound, String> {
    if v.is_null() {
        return Ok(Bound::Null);
    }
    let refuse = || format!("{ERR_SQL}parameter ${n} cannot be read as {ty}: {v:?}");
    Ok(match *ty {
        Type::INT2 => Bound::I16(as_integer(v).and_then(|i| i16::try_from(i).ok()).ok_or_else(refuse)?),
        Type::INT4 => Bound::I32(as_integer(v).and_then(|i| i32::try_from(i).ok()).ok_or_else(refuse)?),
        Type::INT8 => Bound::I64(as_integer(v).ok_or_else(refuse)?),
        Type::FLOAT4 | Type::FLOAT8 => {
            let f = match v {
                ProxyValue::Integer(i) => *i as f64,
                ProxyValue::Real(f) => *f,
                ProxyValue::Text(s) | ProxyValue::Decimal(s) => s.trim().parse().map_err(|_| refuse())?,
                _ => return Err(refuse()),
            };
            if *ty == Type::FLOAT4 { Bound::F32(f as f32) } else { Bound::F64(f) }
        }
        Type::NUMERIC => Bound::Numeric(as_decimal(v).ok_or_else(refuse)?),
        Type::BOOL => Bound::Bool(match v {
            ProxyValue::Integer(i) => *i != 0,
            ProxyValue::Text(s) => match s.trim() {
                "1" | "true" | "t" => true,
                "0" | "false" | "f" => false,
                _ => return Err(refuse()),
            },
            _ => return Err(refuse()),
        }),
        Type::BYTEA => match v {
            ProxyValue::Blob(b) => Bound::Bytes(b.clone()),
            ProxyValue::Text(s) => Bound::Bytes(s.as_bytes().to_vec()),
            _ => return Err(refuse()),
        },
        Type::JSON | Type::JSONB => match v {
            ProxyValue::Text(s) => Bound::Json(serde_json::from_str(s).map_err(|_| refuse())?),
            _ => return Err(refuse()),
        },
        // text, varchar, bpchar, name, unknown — and anything else, which
        // Postgres then casts from text or refuses with its own message.
        _ => Bound::Text(match v {
            ProxyValue::Integer(i) => i.to_string(),
            ProxyValue::Real(f) => real_text(*f),
            ProxyValue::Text(s) | ProxyValue::Decimal(s) => s.clone(),
            ProxyValue::Blob(b) => String::from_utf8_lossy(b).into_owned(),
            ProxyValue::Null => unreachable!(),
        }),
    })
}

fn bind(stmt: &Statement, params: &[ProxyValue]) -> Result<Vec<Bound>, String> {
    if stmt.params().len() != params.len() {
        return Err(format!(
            "{ERR_SQL}statement takes {} parameters, {} were given",
            stmt.params().len(),
            params.len()
        ));
    }
    stmt.params().iter().zip(params).enumerate().map(|(i, (ty, v))| bind_one(ty, v, i + 1)).collect()
}

// When Postgres cannot infer a parameter's type (`SELECT ?`, `? IS NULL`),
// declare one from the value supplied (§5).
fn declared_types(params: &[ProxyValue]) -> Vec<Type> {
    params
        .iter()
        .map(|v| match v {
            ProxyValue::Integer(_) => Type::INT8,
            ProxyValue::Real(_) | ProxyValue::Decimal(_) => Type::NUMERIC,
            ProxyValue::Blob(_) => Type::BYTEA,
            ProxyValue::Null | ProxyValue::Text(_) => Type::TEXT,
        })
        .collect()
}

// ---------------------------------------------------------
// Reading: the column's type → ProxyValue
// ---------------------------------------------------------
fn cell(row: &Row, i: usize) -> Result<ProxyValue, String> {
    let ty = row.columns()[i].type_();
    let get_err = |e: tokio_postgres::Error| format!("{ERR_SQL}reading column {}: {e}", row.columns()[i].name());
    macro_rules! opt {
        ($t:ty, $f:expr) => {
            row.try_get::<_, Option<$t>>(i).map_err(get_err)?.map_or(ProxyValue::Null, $f)
        };
    }
    Ok(match *ty {
        Type::INT2 => opt!(i16, |v| ProxyValue::Integer(v as i64)),
        Type::INT4 => opt!(i32, |v| ProxyValue::Integer(v as i64)),
        Type::INT8 => opt!(i64, ProxyValue::Integer),
        Type::OID => opt!(u32, |v| ProxyValue::Integer(v as i64)),
        Type::FLOAT4 => opt!(f32, |v| ProxyValue::Real(v as f64)),
        Type::FLOAT8 => opt!(f64, ProxyValue::Real),
        Type::NUMERIC => opt!(rust_decimal::Decimal, |v| ProxyValue::Decimal(v.to_string())),
        Type::BOOL => opt!(bool, |v| ProxyValue::Integer(v as i64)),
        Type::BYTEA => opt!(Vec<u8>, ProxyValue::Blob),
        Type::JSON | Type::JSONB => opt!(serde_json::Value, |v| ProxyValue::Text(v.to_string())),
        Type::TIMESTAMP => opt!(chrono::NaiveDateTime, |v| ProxyValue::Text(v.format("%Y-%m-%d %H:%M:%S").to_string())),
        Type::TIMESTAMPTZ => opt!(chrono::DateTime<chrono::Utc>, |v| ProxyValue::Text(
            v.format("%Y-%m-%d %H:%M:%S").to_string()
        )),
        Type::DATE => opt!(chrono::NaiveDate, |v| ProxyValue::Text(v.format("%Y-%m-%d").to_string())),
        _ => opt!(String, ProxyValue::Text),
    })
}


// SQL Postgres could not infer a parameter type for (42P18). Such a failed
// Parse aborts the transaction it ran in, so the statement is remembered here
// and the whole operation retried once, now with declared types (§5).
static NEEDS_TYPES: std::sync::LazyLock<DashMap<String, ()>> = std::sync::LazyLock::new(DashMap::new);

// The error an operation returns to ask its caller for that one retry.
const RETRY_TYPED: &str = "\u{0}proxydb: retry with declared parameter types";

// Prepares (cached per connection). A cached plan whose result type changed
// under it (a tenant migrated mid-flight) is dropped and prepared again by
// `run_query`.
async fn prepare(client: &Object, sql: &str, params: &[ProxyValue]) -> Result<Statement, String> {
    if NEEDS_TYPES.contains_key(sql) {
        return client.prepare_typed_cached(sql, &declared_types(params)).await.map_err(|e| pg_err(ERR_SQL, e));
    }
    match client.prepare_cached(sql).await {
        Ok(stmt) => Ok(stmt),
        Err(e) if sqlstate(&e) == Some("42P18") => {
            metrics::counter!("proxydb_param_cast_fallback_total").increment(1);
            NEEDS_TYPES.insert(sql.to_string(), ());
            Err(RETRY_TYPED.to_string())
        }
        Err(e) => Err(pg_err(ERR_SQL, e)),
    }
}

// Runs `op` again, once, if it asked for the declared-types retry.
async fn with_typed_retry<T, F, Fut>(mut op: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    match op().await {
        Err(e) if e == RETRY_TYPED => op().await,
        other => other,
    }
}

// Why streaming a result stopped.
enum StreamError {
    Pg(tokio_postgres::Error),
    Other(String),
}

// Streams the rows in, converting each as it arrives and stopping once they
// pass `max_bytes` (0 = no cap; lean-runtime L1). `client.query` would buffer
// every row before the first could be counted. Stopping early drops the
// stream; tokio-postgres discards the rest of the reply, and the caller's
// error ends the transaction.
async fn stream_result(
    client: &Object,
    stmt: &Statement,
    refs: &[&(dyn ToSql + Sync)],
    max_bytes: usize,
    used: usize,
) -> Result<ResultSet, StreamError> {
    use futures::TryStreamExt as _;
    let columns = stmt.columns().iter().map(|c| c.name().to_string()).collect();
    let stream = client.query_raw(stmt, refs.iter().copied()).await.map_err(StreamError::Pg)?;
    futures::pin_mut!(stream);
    let mut rows = Vec::new();
    let mut bytes = used;
    while let Some(row) = stream.try_next().await.map_err(StreamError::Pg)? {
        let cells = (0..row.len()).map(|i| cell(&row, i)).collect::<Result<Vec<_>, _>>().map_err(StreamError::Other)?;
        bytes += cells.iter().map(ProxyValue::approx_bytes).sum::<usize>();
        rows.push(cells);
        if max_bytes > 0 && bytes > max_bytes {
            return Err(StreamError::Other(super::too_large(max_bytes)));
        }
    }
    Ok(ResultSet { columns, rows })
}

pub(crate) async fn run_query(client: &Object, sql: &str, params: &[ProxyValue], max_bytes: usize) -> Result<ResultSet, String> {
    run_query_counted(client, sql, params, max_bytes, 0).await
}

// `used`: bytes earlier statements of the same batch already returned.
async fn run_query_counted(
    client: &Object,
    sql: &str,
    params: &[ProxyValue],
    max_bytes: usize,
    used: usize,
) -> Result<ResultSet, String> {
    let stmt = prepare(client, sql, params).await?;
    let bound = bind(&stmt, params)?;
    let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(|b| b as &(dyn ToSql + Sync)).collect();
    match stream_result(client, &stmt, &refs, max_bytes, used).await {
        Ok(rs) => Ok(rs),
        Err(StreamError::Pg(e)) if sqlstate(&e) == Some("0A000") => {
            client.statement_cache.remove(sql, &[]);
            let stmt = prepare(client, sql, params).await?;
            match stream_result(client, &stmt, &refs, max_bytes, used).await {
                Ok(rs) => Ok(rs),
                Err(StreamError::Pg(e)) => Err(pg_err(ERR_SQL, e)),
                Err(StreamError::Other(e)) => Err(e),
            }
        }
        Err(StreamError::Pg(e)) => Err(pg_err(ERR_SQL, e)),
        Err(StreamError::Other(e)) => Err(e),
    }
}

async fn run_execute(client: &Object, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
    let stmt = prepare(client, sql, params).await?;
    let bound = bind(&stmt, params)?;
    let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(|b| b as &(dyn ToSql + Sync)).collect();
    let rows_affected = client.execute(&stmt, &refs).await.map_err(|e| pg_err(ERR_SQL, e))?;
    // Postgres has no rowid; works-core reads none (§5).
    Ok(ExecuteResult { rows_affected, last_insert_rowid: 0 })
}

async fn rollback_quietly(client: &Object) {
    if let Err(e) = client.batch_execute("ROLLBACK").await {
        tracing::warn!(error = %e, "rollback failed; the pool's recycle step will retry it");
    }
}

impl PostgresEngine {
    fn fences(&self) -> Option<&Fences> {
        self.fenced().then_some(&*self.fences)
    }

    // A read on a replica. `Primary` when it must not or could not run there:
    // `refused` when a replica tried and failed, which for a statement that
    // passed the keyword check means it writes (a `WITH … INSERT`).
    async fn query_replica(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> ReadRoute {
        if self.routing == ReadRouting::Primary || !reads_only(sql) {
            metrics::counter!("proxydb_read_route_total", "target" => "primary", "reason" => if self.routing == ReadRouting::Primary { "routing" } else { "non_select" }).increment(1);
            return ReadRoute::Primary { refused: false };
        }
        let replica = match self.pick_replica(t) {
            Ok(r) => r,
            Err(reason) => {
                metrics::counter!("proxydb_read_route_total", "target" => "primary", "reason" => reason).increment(1);
                return ReadRoute::Primary { refused: false };
            }
        };
        // A replica's pool waits at most a moment for a connection: a busy
        // or slow replica must not hold a read the primary can answer.
        let client = match tokio::time::timeout(Duration::from_millis(200), replica.pool.get()).await {
            Ok(Ok(c)) => c,
            _ => {
                replica.rest();
                metrics::counter!("proxydb_read_fallback_total").increment(1);
                return ReadRoute::Primary { refused: false };
            }
        };
        let mut lease = Lease { client: Some(client), _permit: None, open: false };
        let c = lease.opening();
        let attempt = tokio::time::timeout(self.read_timeout, pipelined(c, &read_prelude(t), run_query(c, sql, params, self.max_result_bytes()))).await;
        let Ok(result) = attempt else {
            // Dropping the lease rolls the abandoned read back.
            drop(lease);
            replica.rest();
            metrics::counter!("proxydb_read_fallback_total").increment(1);
            return ReadRoute::Primary { refused: false };
        };
        match result {
            Ok(rs) => {
                lease.end_in_background("COMMIT");
                metrics::counter!("proxydb_read_route_total", "target" => "replica", "reason" => "fresh").increment(1);
                ReadRoute::Done(Ok(rs))
            }
            Err(e) if e == RETRY_TYPED => {
                lease.end_in_background("ROLLBACK");
                ReadRoute::Done(Err(e))
            }
            Err(_) => {
                lease.end_in_background("ROLLBACK");
                // A read-only refusal (25006) or a replica problem: the
                // primary answers instead. A plain SQL error is the
                // statement's own and fails there too, cheaply.
                metrics::counter!("proxydb_read_fallback_total").increment(1);
                ReadRoute::Primary { refused: true }
            }
        }
    }

    async fn query_once(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        let sql = self.sql(sql);
        let refused = match self.query_replica(t, &sql, params).await {
            ReadRoute::Done(result) => return result,
            ReadRoute::Primary { refused } => refused,
        };
        if reads_only(&sql) && !refused {
            let mut lease = self.checkout(t).await?;
            let client = lease.opening();
            match pipelined(client, &read_only_prelude(t), run_query(client, &sql, params, self.max_result_bytes())).await {
                // A read's result is in hand: finish without waiting.
                Ok(rs) => {
                    lease.end_in_background("COMMIT");
                    return Ok(rs);
                }
                Err(e) if is_read_only_refusal(&e) => lease.end_in_background("ROLLBACK"),
                Err(e) => {
                    lease.end_in_background("ROLLBACK");
                    return Err(e);
                }
            }
        }
        // Writes, or what turned out to write: commit before answering, and
        // fence the tenant.
        let mut lease = self.checkout(t).await?;
        let client = lease.opening();
        let result = pipelined(client, &read_prelude(t), run_query(client, &sql, params, self.max_result_bytes())).await;
        match &result {
            Ok(_) => lease.commit(self.fences(), &t.id).await?,
            Err(_) => lease.end_in_background("ROLLBACK"),
        }
        result
    }

    async fn execute_once(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let mut lease = self.checkout(t).await?;
        let sql = self.sql(sql);
        let client = lease.opening();
        match pipelined(client, &write_prelude(t), run_execute(client, &sql, params)).await {
            Ok(r) => {
                lease.commit(self.fences(), &t.id).await?;
                Ok(r)
            }
            Err(e) => {
                let _ = lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
                Err(e)
            }
        }
    }

    async fn batch_once(&self, t: &TenantRef, statements: &[(String, Vec<ProxyValue>)]) -> Result<BatchResult, String> {
        let mut lease = self.checkout(t).await?;
        lease.opening().batch_execute(&write_prelude(t)).await.map_err(|e| pg_err(ERR_TX_BEGIN, e))?;
        let n = statements.len();
        let mut results = Vec::with_capacity(n);
        let mut used = 0usize;
        for (i, (sql, params)) in statements.iter().enumerate() {
            match run_query_counted(lease.client(), &self.sql(sql), params, self.max_result_bytes(), used).await {
                Ok(rs) => {
                    used += rs.approx_bytes();
                    results.push(rs);
                }
                Err(e) => {
                    let _ = lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
                    if e == RETRY_TYPED {
                        return Err(e);
                    }
                    return Err(format!("{e} (statement {} of {n})", i + 1));
                }
            }
        }
        if let Err(e) = lease.commit(self.fences(), &t.id).await {
            tracing::error!(error = %e, "batch commit failed after all statements succeeded");
            return Err(e);
        }
        Ok(BatchResult { results })
    }
}

#[async_trait]
impl Engine for PostgresEngine {
    async fn query(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        with_typed_retry(|| self.query_once(t, sql, params)).await
    }

    async fn execute(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        with_typed_retry(|| self.execute_once(t, sql, params)).await
    }

    async fn batch(&self, t: &TenantRef, statements: &[(String, Vec<ProxyValue>)]) -> Result<BatchResult, String> {
        with_typed_retry(|| self.batch_once(t, statements)).await
    }

    // A whole migration file in one transaction: Postgres has transactional
    // DDL, so a script that fails leaves nothing behind (§6).
    async fn script(&self, t: &TenantRef, sql: &str) -> Result<(), String> {
        let mut lease = self.checkout(t).await?;
        lease.opening().batch_execute(&write_prelude(t)).await.map_err(|e| pg_err(ERR_TX_BEGIN, e))?;
        let body = if self.translate { translate::bridge_script(sql) } else { sql.to_string() };
        match lease.client().batch_execute(&body).await {
            Ok(()) => lease.commit(self.fences(), &t.id).await,
            Err(e) => {
                let _ = lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
                Err(pg_err(ERR_SQL, e))
            }
        }
    }

    async fn begin(&self, t: &TenantRef) -> Result<Box<dyn EngineTx>, String> {
        let mut lease = self.checkout(t).await?;
        // The savepoint lets a failed statement be undone on its own, as in
        // SQLite, instead of aborting the whole transaction.
        let prelude = format!("{}; SAVEPOINT proxydb_stmt", write_prelude(t));
        lease.opening().batch_execute(&prelude).await.map_err(|e| pg_err(ERR_TX_BEGIN, e))?;
        Ok(Box::new(PgTx {
            lease,
            translate: self.translate,
            fences: self.fenced().then(|| self.fences.clone()),
            tenant: t.id.clone(),
            max_result_bytes: self.max_result_bytes(),
        }))
    }
}

pub(crate) struct PgTx {
    // Dropped without commit or rollback (the idle sweep, a vanished client),
    // the lease rolls the transaction back, releasing the tenant lock.
    lease: Lease,
    translate: bool,
    fences: Option<Arc<Fences>>,
    tenant: String,
    max_result_bytes: usize,
}

impl PgTx {
    fn sql(&self, sql: &str) -> String {
        let sql = if self.translate { translate::bridge(sql).0 } else { sql.to_string() };
        translate::placeholders(&sql)
    }

    // Settles one statement so that its failure undoes only itself. SQLite
    // keeps a transaction usable after a failed statement; Postgres aborts it
    // unless the statement ran after a savepoint, which is rolled back to on
    // failure and moved forward on success.
    async fn settle<T>(client: &Object, result: Result<T, String>) -> Result<T, String> {
        let undo = if result.is_ok() {
            "RELEASE SAVEPOINT proxydb_stmt; SAVEPOINT proxydb_stmt"
        } else {
            "ROLLBACK TO SAVEPOINT proxydb_stmt"
        };
        client.batch_execute(undo).await.map_err(|e| pg_err(ERR_SQL, e))?;
        result
    }
}

#[async_trait]
impl EngineTx for PgTx {
    async fn query(&self, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        let client = self.lease.client();
        let sql = self.sql(sql);
        with_typed_retry(|| async { Self::settle(client, run_query(client, &sql, params, self.max_result_bytes).await).await }).await
    }

    async fn execute(&self, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let client = self.lease.client();
        let sql = self.sql(sql);
        with_typed_retry(|| async { Self::settle(client, run_execute(client, &sql, params).await).await }).await
    }

    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        let result = self.lease.commit(self.fences.as_deref(), &self.tenant).await;
        if result.is_err() {
            let _ = self.lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
        }
        result
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), String> {
        self.lease.end("ROLLBACK", ERR_TX_ROLLBACK).await
    }
}

#[cfg(test)]
mod cluster_spec_tests {
    use super::ClusterSpec;

    #[test]
    fn the_cluster_list_parses() {
        let got = ClusterSpec::parse_list("b=postgres://h1/db|replicas=postgres://r1/db, postgres://r2/db; c=postgres://h2/db").unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0], ClusterSpec { name: "b".into(), primary_url: "postgres://h1/db".into(), replica_urls: vec!["postgres://r1/db".into(), "postgres://r2/db".into()] });
        assert_eq!(got[1].replica_urls, Vec::<String>::new());
        assert!(ClusterSpec::parse_list("").unwrap().is_empty());
        assert!(ClusterSpec::parse_list("b").is_err());
        assert!(ClusterSpec::parse_list("b=postgres://h|zones=x").is_err());
    }
}
