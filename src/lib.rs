// The lite build (no `postgres` feature) leaves the registry's and the
// translator's Postgres halves unused; they stay compiled for the SQLite
// paths they share.
#![cfg_attr(all(feature = "server", not(feature = "postgres")), allow(dead_code, unused_imports))]
use serde::{Deserialize, Serialize};

pub mod client;

// Server-only modules: gated behind the `server` feature so a client-only
// consumer (depending on this crate with `default-features = false`) doesn't
// pull in libsql/dashmap/uuid at all — it only needs the trait, the wire
// types below, and the `client` module.
#[cfg(feature = "server")]
mod engine;
#[cfg(feature = "server")]
pub mod registry;
#[cfg(feature = "server")]
mod server;
#[cfg(feature = "server")]
mod util;
#[cfg(feature = "server")]
#[cfg(feature = "postgres")]
mod migrate;
#[cfg(feature = "server")]
#[cfg(feature = "postgres")]
mod migrate_cluster;
#[cfg(feature = "server")]
#[cfg(feature = "postgres")]
mod secret;
#[cfg(feature = "postgres")]
pub use secret::SECRET_KEY_ENV;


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
    // An exact decimal as canonical text ("2.50000"). Only the Postgres
    // engine produces it, for `numeric` columns and for SUM/AVG, which
    // Postgres widens to numeric (docs/plan/postgres.md §6a). Appended last:
    // bincode numbers variants by position, so the five above keep theirs.
    Decimal(String),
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

    pub fn as_decimal(&self) -> Option<&str> {
        match self {
            ProxyValue::Decimal(d) => Some(d),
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

impl ResultSet {
    /// Roughly how many bytes the rows take in memory: the payload of each
    /// value plus a fixed cost per value. For metrics and limits, not exact.
    pub fn approx_bytes(&self) -> usize {
        let names: usize = self.columns.iter().map(String::len).sum();
        let cells: usize = self.rows.iter().flatten().map(ProxyValue::approx_bytes).sum();
        names + cells
    }
}

impl ProxyValue {
    /// Payload bytes plus the enum's own size.
    pub fn approx_bytes(&self) -> usize {
        std::mem::size_of::<ProxyValue>()
            + match self {
                ProxyValue::Text(s) | ProxyValue::Decimal(s) => s.len(),
                ProxyValue::Blob(b) => b.len(),
                _ => 0,
            }
    }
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

// What `tenant_info` reports: which engine holds the tenant, and therefore
// which SQL dialect its callers must speak (docs/plan/postgres.md §3, §5).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TenantInfo {
    pub backend: String,
    pub dialect: String,
}

// What `tenant_status` reports: where the tenant is, and whether it is in
// maintenance (docs/plan/postgres.md §8b). A separate call rather than more
// fields on TenantInfo, because bincode lays struct fields out by position
// and older clients already decode TenantInfo.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TenantStatus {
    pub backend: String,
    /// `active`, `migrating` or `suspended`.
    pub state: String,
    pub maintenance: Option<Maintenance>,
}

/// A maintenance window on one tenant (§8b). `starts_at_ms` in the future is
/// announced, not yet enforced. `ends_at_ms` is what members are told; it
/// never lifts the window by itself.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Maintenance {
    /// `read_only` (writes refused) or `offline` (everything refused).
    pub mode: String,
    pub starts_at_ms: i64,
    pub ends_at_ms: Option<i64>,
}

/// An operator setting a window (admin callers only). `starts_at_ms`
/// `None` means now. `reason` is for operators and never shown to members.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MaintenanceRequest {
    pub mode: String,
    pub starts_at_ms: Option<i64>,
    pub ends_at_ms: Option<i64>,
    pub reason: String,
    pub actor: String,
}

/// What `works-core::pg_tenant_schema()` supplies for a move (§8a): the
/// tables and indexes, then the views and triggers, for one schema version.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TargetSchema {
    pub version: i64,
    pub tables: String,
    pub views: String,
    pub triggers: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TableCopy {
    pub table: String,
    pub rows: u64,
}

/// What a move did, or would do.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MoveReport {
    pub version: i64,
    pub tables: Vec<TableCopy>,
    pub rows: u64,
    /// How long it took: for a preflight, the pause members would see.
    pub millis: u64,
    /// Anything that stops the move. Empty means it can go ahead.
    pub blockers: Vec<String>,
}

/// A rehearsed move, and a fingerprint of the SQLite file it was made
/// against: `engine_migrate` refuses if the file has changed since.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Preflight {
    pub report: MoveReport,
    pub preflight_hash: String,
}

/// A move's record (`proxydb.engine_migrations`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct EngineJob {
    pub job_id: String,
    pub tenant_id: String,
    pub target: String,
    /// `running`, `done`, `failed` (blockers or an error) or `interrupted`.
    pub state: String,
    pub report: Option<MoveReport>,
    pub error: Option<String>,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
}

// ---------------------------------------------------------
// 2. The RPC Contract
// ---------------------------------------------------------
// New methods are appended, never inserted, after execute_batch: tarpc
// derives each method's wire discriminant from its position in this trait,
// and sample/client/client.rs keeps its own hand-duplicated copy — inserting
// a method in the middle would silently shift discriminants for every
// method declared after it.
/// Registering a customer's own Postgres as the home of one tenant
/// (lean-runtime L7, D7). Admin callers only.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ExternalRequest {
    /// `postgres://login:password@host:port/database`. TLS is always on and
    /// verified, whatever the URL's `sslmode` says.
    pub url: String,
    /// The CA (PEM) that signed the server's certificate.
    pub ca_pem: String,
    /// Check only: connect, look, report, save nothing.
    pub check_only: bool,
}

/// What proxydb found on an external server, and whether the tenant's
/// registration is saved.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
pub struct ExternalReport {
    pub tenant_id: String,
    /// `ext:<tenant_id>`: the target of a move there is `postgres:ext:<tenant_id>`.
    pub cluster: String,
    /// The server without its password: `login@host:port/database`.
    pub display: String,
    /// `server_version_num`, 0 when it could not be reached.
    pub server_version: i32,
    pub pgvector: bool,
    /// Why it can't be used. Empty: it can.
    pub problems: Vec<String>,
    pub registered: bool,
    /// The tenant lives there now.
    pub tenant_here: bool,
    /// The last failure to connect, and whether requests are failing fast.
    pub last_error: Option<String>,
    pub breaker_open: bool,
}

/// What `commit_status` knows about a commit key (lean-runtime C).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum CommitStatus {
    /// The batch carrying the key committed, at this time (ms since epoch).
    Committed { at_ms: i64 },
    /// No batch with this key is known to have committed: proxydb never saw
    /// the key, or saw it longer ago than `PROXYDB_COMMIT_KEY_TTL_HOURS`.
    Unknown,
}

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
    // Creates the tenant's database on the engine new tenants go to, and
    // records it in the registry. Idempotent. On the SQLite engine it only
    // records the tenant: the file still appears on first use.
    async fn provision_tenant(tenant_id: String) -> Result<(), String>;
    async fn tenant_info(tenant_id: String) -> Result<TenantInfo, String>;
    // Engine, state and maintenance window. Open to every service caller:
    // works-server needs it for the members' banner.
    async fn tenant_status(tenant_id: String) -> Result<TenantStatus, String>;
    // Admin callers only (PROXYDB_ADMIN_CLIENTS), on the Postgres registry.
    async fn set_maintenance(tenant_id: String, request: MaintenanceRequest) -> Result<(), String>;
    async fn clear_maintenance(tenant_id: String, actor: String) -> Result<(), String>;
    // Moving a tenant between engines (§8a), admin callers only. The
    // preflight rehearses the whole move and rolls it back.
    async fn engine_preflight(tenant_id: String, target: String, schema: TargetSchema) -> Result<Preflight, String>;
    async fn engine_migrate(tenant_id: String, target: String, schema: TargetSchema, preflight_hash: String) -> Result<String, String>;
    async fn engine_job(job_id: String) -> Result<EngineJob, String>;
    // A batch that also records `key`, inside its own transaction (lean-
    // runtime C): the key exists exactly when the batch committed. A key used
    // a second time fails the batch with ERR_SQL and writes nothing, so a
    // batch resent after an unknown outcome can't apply twice.
    async fn execute_batch_keyed(
        tenant_id: String,
        statements: Vec<(String, Vec<ProxyValue>)>,
        key: String,
    ) -> Result<BatchResult, String>;
    // Whether the batch carrying `key` committed. Waits for a batch still
    // running on the tenant. `Unknown` covers a key never seen and one older
    // than PROXYDB_COMMIT_KEY_TTL_HOURS, which has been pruned.
    async fn commit_status(tenant_id: String, key: String) -> Result<CommitStatus, String>;
    // A customer's own Postgres for one tenant (lean-runtime L7), admin
    // callers only. Registering checks the server first and saves nothing
    // unless it passes; moving the tenant there is engine_migrate's, with
    // target `postgres:ext:<tenant_id>`.
    async fn external_register(tenant_id: String, request: ExternalRequest) -> Result<ExternalReport, String>;
    async fn external_status(tenant_id: String) -> Result<ExternalReport, String>;
    // Forgets the registration. Refused while the tenant lives there.
    async fn external_remove(tenant_id: String) -> Result<(), String>;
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
// Followed by a JSON body: {"mode":"read_only","ends_at_ms":…}. Retriable:
// the tenant is in maintenance (or being moved), not broken (§8b).
pub const ERR_TENANT_MAINTENANCE: &str = "Tenant Maintenance: ";
// An admin method from a caller not in PROXYDB_ADMIN_CLIENTS, or a
// control-plane-only caller reaching for a tenant's data.
pub const ERR_FORBIDDEN: &str = "Forbidden: ";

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

#[cfg(feature = "server")]
#[cfg(feature = "postgres")]
pub use engine::postgres::{ClusterSpec, PgSettings, ReadRouting};
#[cfg(feature = "server")]
pub use registry::{Placement, UnknownTenant, DEFAULT_CLUSTER, PGVECTOR_REQUIRED_ENV};
#[cfg(feature = "server")]
pub use server::{caller_identity, serve_connection, AccessPolicy, ProxyServer};
#[cfg(feature = "server")]
pub use server::limits::WriteLimits;
#[cfg(feature = "server")]
pub use server::listen::{frame_limit, serve_tls, tls_acceptor, ListenOptions};
#[cfg(feature = "server")]
pub use util::process_rss_bytes;
#[cfg(feature = "server")]
pub use server::tuning::{Profile, SqliteOptions, Tuning};
#[cfg(feature = "server")]
pub use server::set_sqlite_heap_limit;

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

#[cfg(test)]
mod size_tests {
    use super::*;

    #[test]
    fn a_result_counts_its_payload_and_a_fixed_cost_per_value() {
        let cell = std::mem::size_of::<ProxyValue>();
        let rs = ResultSet {
            columns: vec!["id".into(), "name".into()],
            rows: vec![vec![ProxyValue::Integer(1), ProxyValue::Text("abcde".into())], vec![ProxyValue::Null, ProxyValue::Blob(vec![0; 10])]],
        };
        assert_eq!(rs.approx_bytes(), 6 + 4 * cell + 5 + 10);
    }
}
