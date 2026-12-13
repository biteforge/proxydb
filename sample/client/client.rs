use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tarpc::tokio_util::codec::length_delimited::LengthDelimitedCodec;
use tarpc::{client, context, serde_transport};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{
    self,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio_serde::formats::Bincode;

// ---------------------------------------------------------
// 1. Define the RPC Trait (The Contract)
// ---------------------------------------------------------
// This MUST match the trait defined in your proxy server exactly.
// In a production environment, you would typically place this trait
// in a shared library crate (e.g., `src/lib.rs`) that both the
// server and client binaries import.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum ProxyValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    Decimal(String),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TenantStatus {
    pub backend: String,
    pub state: String,
    pub maintenance: Option<Maintenance>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Maintenance {
    pub mode: String,
    pub starts_at_ms: i64,
    pub ends_at_ms: Option<i64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MaintenanceRequest {
    pub mode: String,
    pub starts_at_ms: Option<i64>,
    pub ends_at_ms: Option<i64>,
    pub reason: String,
    pub actor: String,
}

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

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct MoveReport {
    pub version: i64,
    pub tables: Vec<TableCopy>,
    pub rows: u64,
    pub millis: u64,
    pub blockers: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct Preflight {
    pub report: MoveReport,
    pub preflight_hash: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct EngineJob {
    pub job_id: String,
    pub tenant_id: String,
    pub target: String,
    pub state: String,
    pub report: Option<MoveReport>,
    pub error: Option<String>,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TenantInfo {
    pub backend: String,
    pub dialect: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<ProxyValue>>,
}

// One entry per statement submitted to execute_batch, in order. Only
// populated when the whole batch commits successfully.
#[derive(Serialize, Deserialize, Debug)]
pub struct BatchResult {
    pub results: Vec<ResultSet>,
}

// Returned by mutating statements (execute/tx_execute) instead of a
// ResultSet: how many rows changed, and the rowid SQLite assigned to the
// most recent INSERT on this connection.
#[derive(Serialize, Deserialize, Debug)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

// New methods are appended, never inserted, after execute_batch — tarpc
// derives each method's wire discriminant from its position in this trait,
// so this copy must track src/lib.rs's method order exactly, even though
// this sample's own main() below only exercises the raw/duplicated-trait
// style and doesn't call the transaction methods itself. See
// sample/client/transaction_example.rs for a worked example of begin/
// commit/rollback via the proxydb::client ergonomic wrapper.
/// What `commit_status` knows about a commit key (lean-runtime C).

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
    async fn execute(
        tenant_id: String,
        sql: String,
        params: Vec<ProxyValue>,
    ) -> Result<ExecuteResult, String>;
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
    async fn execute_script(tenant_id: String, sql: String) -> Result<(), String>;
    async fn provision_tenant(tenant_id: String) -> Result<(), String>;
    async fn tenant_info(tenant_id: String) -> Result<TenantInfo, String>;
    async fn tenant_status(tenant_id: String) -> Result<TenantStatus, String>;
    async fn set_maintenance(tenant_id: String, request: MaintenanceRequest) -> Result<(), String>;
    async fn clear_maintenance(tenant_id: String, actor: String) -> Result<(), String>;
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

async fn run_query(
    client: &DatabaseProxyClient,
    tenant_id: String,
    sql: &str,
) -> anyhow::Result<ResultSet> {
    client
        .execute_query(context::current(), tenant_id, sql.to_string(), vec![])
        .await?
        .map_err(anyhow::Error::msg)
}

// Runs multiple statements atomically: all commit together, or none do.
// Useful when a bug or partial failure part-way through must not leave the
// tenant's database in an inconsistent state.
async fn run_batch(
    client: &DatabaseProxyClient,
    tenant_id: String,
    statements: Vec<&str>,
) -> anyhow::Result<BatchResult> {
    let statements = statements
        .into_iter()
        .map(|sql| (sql.to_string(), vec![]))
        .collect();
    client
        .execute_batch(context::current(), tenant_id, statements)
        .await?
        .map_err(anyhow::Error::msg)
}

// Runs a raw multi-statement SQL blob as one call (e.g. a whole migration
// file) — the server's underlying engine splits it, unlike execute_batch,
// which takes a pre-split list of individual statements.
async fn run_script(
    client: &DatabaseProxyClient,
    tenant_id: String,
    sql: &str,
) -> anyhow::Result<()> {
    client
        .execute_script(context::current(), tenant_id, sql.to_string())
        .await?
        .map_err(anyhow::Error::msg)
}

// ---------------------------------------------------------
// 2. mTLS connection helpers
// ---------------------------------------------------------
// The server requires client-cert auth (see src/main.rs), so this sample
// connects the same way any real caller must: present a certificate signed
// by the CA the server trusts, and verify the server's own certificate
// against a CA the client trusts. Paths are sourced from env vars so this
// example stays runnable against any cert set, not just a hardcoded pair.
fn load_certs(path: &str) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let data = std::fs::read(path).with_context(|| format!("reading TLS cert file {path}"))?;
    let certs = rustls_pemfile::certs(&mut data.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing TLS cert file {path}"))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {path}");
    }
    Ok(certs)
}

fn load_private_key(path: &str) -> anyhow::Result<PrivateKeyDer<'static>> {
    let data = std::fs::read(path).with_context(|| format!("reading TLS key file {path}"))?;
    let mut reader = data.as_slice();
    loop {
        match rustls_pemfile::read_one(&mut reader)
            .with_context(|| format!("parsing TLS key file {path}"))?
        {
            Some(rustls_pemfile::Item::Pkcs1Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Pkcs8Key(key)) => return Ok(key.into()),
            Some(rustls_pemfile::Item::Sec1Key(key)) => return Ok(key.into()),
            None => break,
            _ => continue,
        }
    }
    anyhow::bail!("no private key found in {path}")
}

// Reads PROXYDB_TLS_CLIENT_CERT / _CLIENT_KEY / _SERVER_CA / _SERVER_NAME and
// opens an mTLS connection to the proxy, returning a ready-to-use client.
async fn connect_tls(server_addr: (std::net::IpAddr, u16)) -> anyhow::Result<DatabaseProxyClient> {
    let client_cert_path =
        std::env::var("PROXYDB_TLS_CLIENT_CERT").context("PROXYDB_TLS_CLIENT_CERT must be set")?;
    let client_key_path =
        std::env::var("PROXYDB_TLS_CLIENT_KEY").context("PROXYDB_TLS_CLIENT_KEY must be set")?;
    let server_ca_path =
        std::env::var("PROXYDB_TLS_SERVER_CA").context("PROXYDB_TLS_SERVER_CA must be set")?;
    let server_name =
        std::env::var("PROXYDB_TLS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());

    let mut root_store = rustls::RootCertStore::empty();
    for root in load_certs(&server_ca_path)? {
        root_store
            .add(root)
            .context("adding server CA certificate to trust store")?;
    }

    let client_certs = load_certs(&client_cert_path)?;
    let client_key = load_private_key(&client_key_path)?;

    let config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_client_auth_cert(client_certs, client_key)
        .context("invalid client TLS certificate/key pair")?;

    let domain = ServerName::try_from(server_name).context("invalid PROXYDB_TLS_SERVER_NAME")?;
    let connector = TlsConnector::from(Arc::new(config));

    let stream = TcpStream::connect(server_addr).await?;
    let tls_stream = connector.connect(domain, stream).await?;

    let mut codec_builder = LengthDelimitedCodec::builder();
    codec_builder.max_frame_length(usize::MAX);
    let transport = serde_transport::new(codec_builder.new_framed(tls_stream), Bincode::default());

    Ok(DatabaseProxyClient::new(client::Config::default(), transport).spawn())
}

// ---------------------------------------------------------
// 3. Standalone Client Application
// ---------------------------------------------------------
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server_addr = (std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 8443);

    println!(
        "⏳ Connecting (mTLS) to tarpc Turso Proxy at {}:{}...",
        server_addr.0, server_addr.1
    );

    let client = connect_tls(server_addr).await?;

    // We'll use a new tenant for this test
    let tenant = "tenant_beta".to_string();

    println!("--------------------------------------------------");
    println!("👤 Connected! Executing queries for: {}", tenant);
    println!("--------------------------------------------------");

    // provision_tenant is idempotent: it creates the tenant on the engine new
    // tenants go to (a Postgres schema, or nothing yet for SQLite, whose file
    // appears on first use). tenant_info says which engine — and so which SQL
    // dialect — the tenant is on.
    client.provision_tenant(context::current(), tenant.clone()).await?.map_err(anyhow::Error::msg)?;
    let info = client.tenant_info(context::current(), tenant.clone()).await?.map_err(anyhow::Error::msg)?;
    println!("➤ {} is on {} (dialect {})", tenant, info.backend, info.dialect);

    // // Query 1: Create a table
    println!("➤ Sending Query 1 (CREATE TABLE)...");
    let _ = run_query(
        &client,
        tenant.clone(),
        "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, role TEXT);",
    )
    .await?;

    // execute_script example: a multi-statement blob (as you'd load from a
    // migration file) run in one round-trip, letting the server split it —
    // handy for schema setup where every statement is fixed up front.
    println!("➤ Sending a multi-statement script (index + seed row)...");
    run_script(
        &client,
        tenant.clone(),
        "CREATE INDEX IF NOT EXISTS idx_users_role ON users (role); \
         INSERT INTO users (name, role) VALUES ('Seed', 'Viewer');",
    )
    .await?;

    // Batch example: multiple statements committed atomically in one
    // round-trip. All three inserts land together, or none do.
    println!("➤ Sending an atomic batch (3 INSERTs)...");
    let batch = run_batch(
        &client,
        tenant.clone(),
        vec![
            "INSERT INTO users (name, role) VALUES ('Alice', 'Admin');",
            "INSERT INTO users (name, role) VALUES ('Bob', 'Editor');",
            "INSERT INTO users (name, role) VALUES ('Carol', 'Viewer');",
        ],
    )
    .await?;
    println!(
        "✅ Batch committed, {} statement results returned",
        batch.results.len()
    );

    // Rollback example: the second statement is invalid SQL, so the whole
    // batch (including the otherwise-valid first INSERT) is rolled back.
    println!("➤ Sending a batch with a deliberately failing statement...");
    match run_batch(
        &client,
        tenant.clone(),
        vec![
            "INSERT INTO users (name, role) VALUES ('Dave', 'Admin');",
            "INSERT INTO not_a_real_table VALUES (1);",
        ],
    )
    .await
    {
        Ok(_) => eprintln!("⚠️ expected the batch to fail, but it succeeded"),
        Err(err) => println!("✅ Batch rolled back as expected: {}", err),
    }

    let limit = 1000;

    let client_insert = client.clone();
    let tenant_insert = tenant.clone();
    let insert_task = tokio::spawn(async move {
        for i in 1..=limit {
            let sql = format!(
                "INSERT INTO users (name, role) VALUES ('User{}', 'Role{}');",
                i, i
            );
            println!("➤ Sending Query 2 (INSERT) for User{}...", i);
            if let Err(err) = run_query(&client_insert, tenant_insert.clone(), &sql).await {
                eprintln!("INSERT failed for User{}: {}", i, err);
                break;
            }
        }
    });

    let client_select = client.clone();
    let tenant_select = tenant.clone();
    let select_task = tokio::spawn(async move {
        for i in 1..=limit {
            println!("➤ Sending Query {} (SELECT)...", i);
            if let Err(err) = run_query(
                &client_select,
                tenant_select.clone(),
                "SELECT * FROM users;",
            )
            .await
            {
                eprintln!("SELECT failed at iteration {}: {}", i, err);
                break;
            }
        }
    });

    let _ = tokio::join!(insert_task, select_task);

    Ok(())
}
