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
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, RecyclingMethod};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::types::{IsNull, ToSql, Type};
use tokio_postgres::{Row, Statement};

use super::translate;
use super::{Engine, EngineTx};
use crate::registry::TenantRef;
use crate::{
    BatchResult, ExecuteResult, ProxyValue, ResultSet, ERR_DB_CONNECT, ERR_SQL, ERR_TX_BEGIN, ERR_TX_COMMIT,
    ERR_TX_ROLLBACK,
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
}

/// Builds the primary pool. Every connection starts in UTC with the
/// timeouts set, and is reset on its way back into use.
pub fn primary_pool(s: &PgSettings) -> Result<Pool, String> {
    let mut cfg = tokio_postgres::Config::from_str(&s.primary_url).map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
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
    Pool::builder(manager).max_size(s.write_pool_max).build().map_err(|e| format!("{ERR_DB_CONNECT}{e}"))
}

pub(crate) struct PostgresEngine {
    pool: Pool,
    translate: bool,
    tenant_concurrency: usize,
    tenant_permits: DashMap<String, Arc<Semaphore>>,
}

impl PostgresEngine {
    pub(crate) fn new(pool: Pool, settings: &PgSettings) -> Self {
        PostgresEngine {
            pool,
            translate: settings.translate,
            tenant_concurrency: settings.tenant_concurrency.max(1),
            tenant_permits: DashMap::new(),
        }
    }

    // One tenant may hold at most `tenant_concurrency` connections, so a busy
    // tenant cannot take the whole shared pool.
    async fn checkout(&self, t: &TenantRef) -> Result<Lease, String> {
        let sem = self
            .tenant_permits
            .entry(t.id.clone())
            .or_insert_with(|| Arc::new(Semaphore::new(self.tenant_concurrency)))
            .clone();
        let permit = sem.acquire_owned().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        let client = self.pool.get().await.map_err(|e| format!("{ERR_DB_CONNECT}{e}"))?;
        Ok(Lease { client: Some(client), _permit: permit, open: false })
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

// The statements that point a connection at a tenant, all `LOCAL` to a
// transaction so they end with it. A write also takes the tenant lock. If any
// of them fails the transaction is aborted, so a statement sent behind them
// can never run as anyone but the tenant.
fn read_prelude(t: &TenantRef) -> String {
    format!("BEGIN; SET LOCAL ROLE \"{0}\"; SET LOCAL search_path TO \"{0}\", proxydb_fn", t.schema)
}

fn write_prelude(t: &TenantRef) -> String {
    format!(
        "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL ROLE \"{0}\"; SET LOCAL search_path TO \"{0}\", proxydb_fn; \
         SELECT pg_advisory_xact_lock({LOCK_NAMESPACE}, {1})",
        t.schema, t.lock_key
    )
}

// Whether `execute_query` SQL only reads: its first keyword, past comments
// and whitespace, is SELECT, WITH or VALUES (§4's non-SELECT guard).
fn reads_only(sql: &str) -> bool {
    let mut rest = sql.trim_start();
    loop {
        if let Some(r) = rest.strip_prefix("--") {
            rest = r.split_once('\n').map_or("", |(_, r)| r).trim_start();
        } else if let Some(r) = rest.strip_prefix("/*") {
            rest = r.split_once("*/").map_or("", |(_, r)| r).trim_start();
        } else {
            break;
        }
    }
    let word: String = rest.chars().take_while(|c| c.is_ascii_alphabetic()).collect::<String>().to_ascii_uppercase();
    matches!(word.as_str(), "SELECT" | "WITH" | "VALUES")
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
    _permit: OwnedSemaphorePermit,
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

fn pg_err(prefix: &str, e: tokio_postgres::Error) -> String {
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
fn real_text(f: f64) -> String {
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

fn result_set(stmt: &Statement, rows: &[Row]) -> Result<ResultSet, String> {
    let columns = stmt.columns().iter().map(|c| c.name().to_string()).collect();
    let rows = rows
        .iter()
        .map(|r| (0..r.len()).map(|i| cell(r, i)).collect::<Result<Vec<_>, _>>())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ResultSet { columns, rows })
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

async fn run_query(client: &Object, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
    let stmt = prepare(client, sql, params).await?;
    let bound = bind(&stmt, params)?;
    let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(|b| b as &(dyn ToSql + Sync)).collect();
    match client.query(&stmt, &refs).await {
        Ok(rows) => result_set(&stmt, &rows),
        Err(e) if sqlstate(&e) == Some("0A000") => {
            client.statement_cache.remove(sql, &[]);
            let stmt = prepare(client, sql, params).await?;
            let rows = client.query(&stmt, &refs).await.map_err(|e| pg_err(ERR_SQL, e))?;
            result_set(&stmt, &rows)
        }
        Err(e) => Err(pg_err(ERR_SQL, e)),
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
    async fn query_once(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String> {
        let mut lease = self.checkout(t).await?;
        let sql = self.sql(sql);
        let client = lease.opening();
        let result = pipelined(client, &read_prelude(t), run_query(client, &sql, params)).await;
        match &result {
            // A read's result is in hand: finish without waiting.
            Ok(_) if reads_only(&sql) => lease.end_in_background("COMMIT"),
            Ok(_) => lease.end("COMMIT", ERR_TX_COMMIT).await?,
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
                lease.end("COMMIT", ERR_TX_COMMIT).await?;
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
        for (i, (sql, params)) in statements.iter().enumerate() {
            match run_query(lease.client(), &self.sql(sql), params).await {
                Ok(rs) => results.push(rs),
                Err(e) => {
                    let _ = lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
                    if e == RETRY_TYPED {
                        return Err(e);
                    }
                    return Err(format!("{e} (statement {} of {n})", i + 1));
                }
            }
        }
        if let Err(e) = lease.end("COMMIT", ERR_TX_COMMIT).await {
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
            Ok(()) => lease.end("COMMIT", ERR_TX_COMMIT).await,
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
        Ok(Box::new(PgTx { lease, translate: self.translate }))
    }
}

pub(crate) struct PgTx {
    // Dropped without commit or rollback (the idle sweep, a vanished client),
    // the lease rolls the transaction back, releasing the tenant lock.
    lease: Lease,
    translate: bool,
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
        with_typed_retry(|| async { Self::settle(client, run_query(client, &sql, params).await).await }).await
    }

    async fn execute(&self, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String> {
        let client = self.lease.client();
        let sql = self.sql(sql);
        with_typed_retry(|| async { Self::settle(client, run_execute(client, &sql, params).await).await }).await
    }

    async fn commit(mut self: Box<Self>) -> Result<(), String> {
        let result = self.lease.end("COMMIT", ERR_TX_COMMIT).await;
        if result.is_err() {
            let _ = self.lease.end("ROLLBACK", ERR_TX_ROLLBACK).await;
        }
        result
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), String> {
        self.lease.end("ROLLBACK", ERR_TX_ROLLBACK).await
    }
}
