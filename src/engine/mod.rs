// ---------------------------------------------------------
// Storage engines (docs/plan/postgres.md §3)
// ---------------------------------------------------------
// `ProxyServer` owns everything that does not depend on where a tenant's
// rows live — validation, transaction sessions, the idle sweeps, metrics,
// the `ERR_*` prefixes — and hands each statement to the tenant's engine.
// An engine owns only the database side: opening connections, running SQL,
// and mapping engine values to and from `ProxyValue`.

use async_trait::async_trait;

use crate::registry::TenantRef;
use crate::{BatchResult, ExecuteResult, ProxyValue, ResultSet};

#[cfg(feature = "postgres")]
pub(crate) mod postgres;
pub(crate) mod sqlite;
pub(crate) mod translate;

/// The refusal for a result over `PROXYDB_MAX_RESULT_MB` (D3: an existing
/// prefix and a plain sentence, so works-core needs no new classification).
pub(crate) fn too_large(max_bytes: usize) -> String {
    format!(
        "{}result exceeds the {} MiB limit; page it with LIMIT/OFFSET",
        crate::ERR_SQL,
        (max_bytes >> 20).max(1)
    )
}

#[async_trait]
pub(crate) trait Engine: Send + Sync {
    async fn query(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String>;
    async fn execute(&self, t: &TenantRef, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String>;
    // All-or-nothing: either every statement ran and the batch committed, or
    // nothing did. The statement count limit is checked by the caller.
    async fn batch(&self, t: &TenantRef, statements: &[(String, Vec<ProxyValue>)]) -> Result<BatchResult, String>;
    async fn script(&self, t: &TenantRef, sql: &str) -> Result<(), String>;
    // Opens an interactive transaction that excludes every other write to the
    // tenant until it is committed or rolled back (SQLite's BEGIN IMMEDIATE,
    // Postgres's tenant advisory lock — §7).
    async fn begin(&self, t: &TenantRef) -> Result<Box<dyn EngineTx>, String>;
}

#[async_trait]
pub(crate) trait EngineTx: Send {
    async fn query(&self, sql: &str, params: &[ProxyValue]) -> Result<ResultSet, String>;
    async fn execute(&self, sql: &str, params: &[ProxyValue]) -> Result<ExecuteResult, String>;
    async fn commit(self: Box<Self>) -> Result<(), String>;
    async fn rollback(self: Box<Self>) -> Result<(), String>;
}
