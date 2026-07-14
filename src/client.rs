// ---------------------------------------------------------
// sqlx-flavored ergonomic client
// ---------------------------------------------------------
// Wraps the raw tarpc-generated `DatabaseProxyClient` with query/get/select/
// execute plus begin/commit/rollback, mirroring sqlx's Pool/Transaction
// split. Every operation takes a `params: &[ProxyValue]` bind-parameter
// slice (empty for a param-free statement) — no generic FromRow/typed
// deserialization beyond `ProxyValue` itself (that's sqlx's derive-macro
// territory, intentionally out of scope).

use crate::{DatabaseProxyClient, ExecuteResult, ProxyValue, ResultSet};
use std::sync::Arc;
use tarpc::context;

/// A single row from a `query`/`select`/`get` result. Column names are
/// shared (via `Arc`) across every row from the same call rather than
/// duplicated per row.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<[String]>,
    values: Vec<ProxyValue>,
}

impl Row {
    pub fn get(&self, column: &str) -> Option<&ProxyValue> {
        self.columns
            .iter()
            .position(|c| c == column)
            .and_then(|i| self.values.get(i))
    }

    pub fn column(&self, index: usize) -> Option<&ProxyValue> {
        self.values.get(index)
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

// Shared by ProxyClient and Transaction so the ResultSet -> Vec<Row>
// conversion isn't duplicated between them.
fn rows_from_result_set(result: ResultSet) -> Vec<Row> {
    let columns: Arc<[String]> = result.columns.into();
    result
        .rows
        .into_iter()
        .map(|values| Row {
            columns: columns.clone(),
            values,
        })
        .collect()
}

/// Ergonomic wrapper around a raw `DatabaseProxyClient` bound to one tenant.
/// Autocommit only — for a multi-statement interactive transaction, use
/// `begin()`.
#[derive(Clone)]
pub struct ProxyClient {
    inner: DatabaseProxyClient,
    tenant_id: String,
}

impl ProxyClient {
    pub fn new(inner: DatabaseProxyClient, tenant_id: impl Into<String>) -> Self {
        ProxyClient {
            inner,
            tenant_id: tenant_id.into(),
        }
    }

    /// Raw query, returning every column and row as-is.
    pub async fn query(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ResultSet> {
        self.inner
            .execute_query(
                context::current(),
                self.tenant_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// All rows, wrapped for column-name access.
    pub async fn select(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql, params).await?))
    }

    /// The first row, or `None` if the query returned no rows.
    pub async fn get(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql, params).await?.into_iter().next())
    }

    /// A mutating statement (INSERT/UPDATE/DELETE), autocommit. Returns
    /// affected-row metadata instead of rows.
    pub async fn execute(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ExecuteResult> {
        self.inner
            .execute(
                context::current(),
                self.tenant_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Runs a raw multi-statement SQL blob (e.g. a whole migration file) as
    /// one call, letting the server's underlying engine split it — unlike
    /// `execute`, which runs exactly one statement. Not itself wrapped in a
    /// transaction: whether the blob's statements are atomic depends on any
    /// BEGIN/COMMIT it contains itself.
    pub async fn execute_script(&self, sql: &str) -> anyhow::Result<()> {
        self.inner
            .execute_script(context::current(), self.tenant_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Opens an interactive transaction on this tenant. See `Transaction`'s
    /// docs for the locking tradeoff this implies.
    pub async fn begin(&self) -> anyhow::Result<Transaction> {
        let tx_id = self
            .inner
            .begin_transaction(context::current(), self.tenant_id.clone())
            .await?
            .map_err(anyhow::Error::msg)?;
        Ok(Transaction {
            inner: self.inner.clone(),
            tx_id,
            finished: false,
        })
    }
}

/// An open interactive transaction. Holds the tenant's connection lock
/// server-side for its entire lifetime, so every other request for this
/// tenant — including other `begin()` calls — queues behind it until
/// `commit()`/`rollback()` runs (or the server's idle-transaction timeout,
/// `PROXYDB_TX_TIMEOUT_SECS`, force-rolls it back). Keep transactions short.
///
/// `commit`/`rollback` consume `self` by value, matching sqlx: once a
/// transaction ends there's no lingering handle left to misuse.
pub struct Transaction {
    inner: DatabaseProxyClient,
    tx_id: String,
    finished: bool,
}

impl Transaction {
    pub async fn query(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ResultSet> {
        self.inner
            .tx_query(
                context::current(),
                self.tx_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn select(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql, params).await?))
    }

    pub async fn get(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql, params).await?.into_iter().next())
    }

    pub async fn execute(&self, sql: &str, params: &[ProxyValue]) -> anyhow::Result<ExecuteResult> {
        self.inner
            .tx_execute(
                context::current(),
                self.tx_id.clone(),
                sql.to_string(),
                params.to_vec(),
            )
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn commit(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .commit_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn rollback(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .rollback_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Best-effort only: Drop can't do async work, so this can't actually
        // commit/rollback over the network. It just warns for the "forgot to
        // call commit/rollback but the process kept running" case. The real
        // safety net against a dropped connection or a crashed client is the
        // server's idle-transaction timeout sweep (PROXYDB_TX_TIMEOUT_SECS),
        // since Drop never runs at all if the process just dies.
        if !self.finished {
            tracing::warn!(
                tx_id = %self.tx_id,
                "Transaction dropped without commit()/rollback() — the tenant's \
                 connection stays locked server-side until PROXYDB_TX_TIMEOUT_SECS \
                 expires and force-rolls it back"
            );
        }
    }
}

// RPC-driven paths (query/get/select/execute/begin/commit/rollback) need a
// real server and are covered as integration tests in
// tests/transactions.rs. What's unit-testable here without one is the pure
// ResultSet -> Row conversion.
#[cfg(test)]
mod tests {
    use super::*;

    fn sample_result_set() -> ResultSet {
        ResultSet {
            columns: vec!["id".to_string(), "name".to_string()],
            rows: vec![
                vec![
                    ProxyValue::Integer(1),
                    ProxyValue::Text("alice".to_string()),
                ],
                vec![ProxyValue::Integer(2), ProxyValue::Text("bob".to_string())],
            ],
        }
    }

    #[test]
    fn rows_from_result_set_maps_columns_and_values() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("id"), Some(&ProxyValue::Integer(1)));
        assert_eq!(
            rows[0].get("name"),
            Some(&ProxyValue::Text("alice".to_string()))
        );
        assert_eq!(rows[1].get("id"), Some(&ProxyValue::Integer(2)));
        assert_eq!(
            rows[1].get("name"),
            Some(&ProxyValue::Text("bob".to_string()))
        );
    }

    #[test]
    fn rows_from_empty_result_set_is_empty() {
        let empty = ResultSet {
            columns: vec!["id".to_string()],
            rows: vec![],
        };
        assert!(rows_from_result_set(empty).is_empty());
    }

    #[test]
    fn row_get_returns_none_for_unknown_column() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].get("does_not_exist"), None);
    }

    #[test]
    fn row_column_returns_value_by_index_and_none_out_of_range() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].column(0), Some(&ProxyValue::Integer(1)));
        assert_eq!(
            rows[0].column(1),
            Some(&ProxyValue::Text("alice".to_string()))
        );
        assert_eq!(rows[0].column(2), None);
    }

    #[test]
    fn row_columns_returns_column_names() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(
            rows[0].columns().to_vec(),
            vec!["id".to_string(), "name".to_string()]
        );
    }

    #[test]
    fn rows_share_the_same_columns_allocation() {
        // Every row from the same call should point at the same underlying
        // Arc<[String]> rather than each carrying its own copy of the
        // column names.
        let rows = rows_from_result_set(sample_result_set());
        assert!(Arc::ptr_eq(&rows[0].columns, &rows[1].columns));
    }

    #[test]
    fn null_and_empty_string_are_distinguishable() {
        // The bug this whole ProxyValue type exists to fix: proxydb used to
        // stringify every cell, collapsing NULL and "" into the same "".
        let result = ResultSet {
            columns: vec!["a".to_string(), "b".to_string()],
            rows: vec![vec![ProxyValue::Null, ProxyValue::Text(String::new())]],
        };
        let rows = rows_from_result_set(result);
        assert!(rows[0].get("a").unwrap().is_null());
        assert_eq!(rows[0].get("b"), Some(&ProxyValue::Text(String::new())));
        assert!(!rows[0].get("b").unwrap().is_null());
    }
}
